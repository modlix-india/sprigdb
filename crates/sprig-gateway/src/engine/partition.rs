//! A partitioned engine table's rows and their partitions. The rows stay
//! in the table's one storage unit; the partitioning decides what a row
//! may hold (1526 for a value no `RANGE` or `LIST` partition takes), which
//! rows `PARTITION (p)` names, and which rows dropping or truncating a
//! partition deletes.
//!
//! ```text
//! RANGE (e)          the first partition whose bound is above e (NULL: the first)
//! LIST (e)           the partition listing e (NULL: the one listing NULL)
//! RANGE COLUMNS (c)  the first bound above the row's columns, compared in order
//! LIST COLUMNS (c)   the partition listing the row's columns
//! HASH (e)           |e| mod n (NULL: 0)
//! LINEAR HASH (e)    e's low bits under the next power of two, halved while
//!                    at or above n (the servers' documented algorithm)
//! KEY                the servers' own hash: not known here
//! ```

use sprig_common::{Result, SprigError};
use sprig_plan::access::KeyRange;
use std::cmp::Ordering;
use std::ops::Bound;

use super::define::partition::{Lit, Method, Spec, Values};
use super::expr::{self, Args, CExpr, CmpCx};
use super::row::Datum;
use super::table::TableDef;

tokio::task_local! {
    /// A statement's `PARTITION (p, ...)` of an `INSERT`, `REPLACE` or
    /// `UPDATE`: the table object and the partitions a written row must be
    /// in (else 1748).
    pub(crate) static SELECTED: (u32, Vec<usize>);

    /// An `EXPLAIN` whose statement names partitions (`t PARTITION (p,
    /// ...)`): per table object, the partitions named. The partitions it
    /// shows for that table are cut to them.
    pub(crate) static EXPLAINED: Vec<(u32, Vec<usize>)>;
}

/// The partitions an `EXPLAIN` running under [`EXPLAINED`] names for table
/// object `object`; `None`: all.
pub(crate) fn explained(object: u32) -> Option<Vec<usize>> {
    EXPLAINED
        .try_with(|v| v.iter().find(|(o, _)| *o == object).map(|(_, p)| p.clone()))
        .ok()
        .flatten()
}

/// A table's partitioning as rows are judged by it.
#[derive(Debug)]
pub(crate) struct Rule {
    pub spec: Spec,
    /// The expression of `RANGE`, `LIST` and `HASH`.
    pub expr: Option<CExpr>,
    /// The columns of `COLUMNS` partitioning (positions in the table).
    pub cols: Vec<usize>,
}

/// Where a row goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Placed {
    /// Partition `usize`.
    In(usize),
    /// No partition takes it: the value as 1526 prints it.
    Nowhere(String),
    /// `KEY` partitioning: the servers' hash isn't known here.
    Unknown,
}

#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)] // the servers' integer of a value
fn int_of(d: &Datum) -> Option<i64> {
    match d {
        Datum::Int(v) => Some(*v),
        Datum::UInt(v) | Datum::Bit(v) => Some(*v as i64),
        Datum::Year(y) => Some(i64::from(*y)),
        Datum::Double(f) => Some(f.round() as i64),
        Datum::Float(f) => Some(f.round() as i64),
        Datum::Decimal(d) => d.to_string().parse::<f64>().ok().map(|f| f.round() as i64),
        _ => None,
    }
}

/// `v`'s partition of `n` under `LINEAR HASH` (on `v`'s two's
/// complement bits, as the servers compute it).
#[allow(clippy::cast_sign_loss)]
fn linear(v: i64, n: u64) -> u64 {
    let mut pow = n.max(1).next_power_of_two();
    let mut k = (v as u64) & (pow - 1);
    while k >= n && pow > 1 {
        pow >>= 1;
        k &= pow - 1;
    }
    k
}

impl Rule {
    /// The rule of `spec` over `def`'s columns.
    pub(crate) fn new(spec: Spec, expr: Option<CExpr>, def: &TableDef) -> Self {
        let cols = if spec.columns {
            spec.cols.iter().filter_map(|c| def.column(c)).collect()
        } else {
            Vec::new()
        };
        Self { spec, expr, cols }
    }

    /// The value the partitioning expression gives `row` (`None`: NULL).
    fn value(&self, row: &[Datum], a: &Args<'_>) -> Result<Option<i64>> {
        let Some(e) = &self.expr else {
            return Ok(None);
        };
        let d = expr::eval(e, row, a)?;
        Ok(int_of(&d))
    }

    /// Where `row` of `def` goes.
    ///
    /// # Errors
    /// The expression's.
    pub(crate) fn place(&self, def: &TableDef, row: &[Datum], a: &Args<'_>) -> Result<Placed> {
        let n = self.spec.parts.len();
        if self.spec.columns {
            return Ok(self.place_columns(def, row, a));
        }
        match self.spec.method {
            Method::Key => Ok(Placed::Unknown),
            Method::Hash => {
                // NULL hashes as the smallest BIGINT, as the servers place it.
                let v = self.value(row, a)?.unwrap_or(i64::MIN);
                let k = if self.spec.linear {
                    linear(v, n as u64)
                } else {
                    v.unsigned_abs() % (n.max(1) as u64)
                };
                Ok(Placed::In(usize::try_from(k).unwrap_or(0)))
            }
            Method::Range => {
                let v = self.value(row, a)?;
                let Some(v) = v else {
                    return Ok(Placed::In(0));
                };
                for (i, p) in self.spec.parts.iter().enumerate() {
                    if let Values::LessThan(b) = &p.values {
                        match b.first() {
                            Some(Lit::Max) => return Ok(Placed::In(i)),
                            Some(Lit::Int(hi)) if v < *hi => return Ok(Placed::In(i)),
                            _ => {}
                        }
                    }
                }
                Ok(Placed::Nowhere(v.to_string()))
            }
            Method::List => {
                let v = self.value(row, a)?;
                let want = v.map_or(Lit::Null, Lit::Int);
                for (i, p) in self.spec.parts.iter().enumerate() {
                    if let Values::In(items) = &p.values
                        && items.iter().any(|t| t.first() == Some(&want))
                    {
                        return Ok(Placed::In(i));
                    }
                }
                Ok(Placed::Nowhere(
                    v.map_or_else(|| "NULL".to_owned(), |x| x.to_string()),
                ))
            }
        }
    }

    /// Row value `d` of column `c` against literal `l`.
    fn cmp(def: &TableDef, c: usize, d: &Datum, l: &Lit, a: &Args<'_>) -> Option<Ordering> {
        let lit = match l {
            Lit::Int(v) => Datum::Int(*v),
            Lit::Str(s) => Datum::Str(bytes::Bytes::from(s.clone().into_bytes())),
            Lit::Null => Datum::Null,
            Lit::Max => return Some(Ordering::Less),
        };
        if matches!(d, Datum::Null) || matches!(lit, Datum::Null) {
            // NULL sorts below every value, as the servers place it.
            return Some(match (d, &lit) {
                (Datum::Null, Datum::Null) => Ordering::Equal,
                (Datum::Null, _) => Ordering::Less,
                _ => Ordering::Greater,
            });
        }
        let col = def.columns.get(c)?;
        let cx = CmpCx {
            collation: col.collation,
            mb3: col.mb3,
            text_right: true,
            ..CmpCx::default()
        };
        expr::compare(d, &lit, &cx, &a.env, "<").ok().flatten()
    }

    fn place_columns(&self, def: &TableDef, row: &[Datum], a: &Args<'_>) -> Placed {
        let vals: Vec<&Datum> = self
            .cols
            .iter()
            .map(|&c| row.get(c).unwrap_or(&Datum::Null))
            .collect();
        let shown = || {
            vals.iter()
                .map(|d| match d {
                    Datum::Null => "NULL".to_owned(),
                    Datum::Int(v) => v.to_string(),
                    Datum::UInt(v) => v.to_string(),
                    Datum::Str(b) => format!("'{}'", String::from_utf8_lossy(b)),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
                .join(",")
        };
        for (i, p) in self.spec.parts.iter().enumerate() {
            match &p.values {
                Values::LessThan(b) => {
                    let mut below = false;
                    for (k, l) in b.iter().enumerate() {
                        let c = self.cols.get(k).copied().unwrap_or(0);
                        match Self::cmp(def, c, vals.get(k).copied().unwrap_or(&Datum::Null), l, a)
                        {
                            Some(Ordering::Less) => {
                                below = true;
                                break;
                            }
                            Some(Ordering::Equal) => {}
                            _ => break,
                        }
                    }
                    if below {
                        return Placed::In(i);
                    }
                }
                Values::In(items) => {
                    let hit = items.iter().any(|t| {
                        t.iter().enumerate().all(|(k, l)| {
                            let c = self.cols.get(k).copied().unwrap_or(0);
                            Self::cmp(def, c, vals.get(k).copied().unwrap_or(&Datum::Null), l, a)
                                == Some(Ordering::Equal)
                        })
                    });
                    if hit {
                        return Placed::In(i);
                    }
                }
                Values::None => {}
            }
        }
        let _ = shown;
        Placed::Nowhere("from column_list".to_owned())
    }
}

/// The most integers of an interval the servers try one at a time when
/// their partitioning can't place a whole interval (a `HASH`, or an
/// expression other than a bare column); a wider interval may be in every
/// partition. Black-box, both servers: `HASH (id DIV 40)` prunes `id
/// BETWEEN 40 AND 71` to one partition, `BETWEEN 40 AND 72` not.
const WALK: i128 = 32;

/// An interval of a range's integer values: its ends, closed (`None`:
/// open), and whether `NULL` is in it.
struct Ints {
    lo: Option<i128>,
    hi: Option<i128>,
    null: bool,
    /// The values are unsigned.
    unsigned: bool,
}

/// An integer key value (`None`: not an integer).
fn int_value(d: &Datum) -> Option<i128> {
    match d {
        Datum::Int(v) => Some(i128::from(*v)),
        Datum::UInt(v) => Some(i128::from(*v)),
        _ => None,
    }
}

/// `r`'s one-column values as an integer interval; `None` when a bound
/// isn't an integer.
fn ints(r: &KeyRange) -> Option<Ints> {
    let mut unsigned = false;
    let mut null = false;
    let mut first = |b: &Bound<Vec<Datum>>| -> Option<Option<i128>> {
        match b {
            Bound::Unbounded => {
                null = true;
                Some(None)
            }
            Bound::Included(v) | Bound::Excluded(v) if v.first().is_none_or(Datum::is_null) => {
                null |= matches!(b, Bound::Included(_));
                Some(None)
            }
            Bound::Included(v) => {
                unsigned |= matches!(v[0], Datum::UInt(_));
                int_value(&v[0]).map(Some)
            }
            Bound::Excluded(v) => {
                unsigned |= matches!(v[0], Datum::UInt(_));
                int_value(&v[0]).map(|x| Some(x + 1))
            }
        }
    };
    let lo = first(&r.start)?;
    let hi = match &r.end {
        Bound::Unbounded => None,
        Bound::Included(v) | Bound::Excluded(v) if v.first().is_none_or(Datum::is_null) => {
            // Up to NULL: only NULL (NULL sorts first).
            return Some(Ints {
                lo: Some(1),
                hi: Some(0),
                null,
                unsigned,
            });
        }
        Bound::Included(v) => Some(int_value(&v[0])?),
        Bound::Excluded(v) => Some(int_value(&v[0])? - 1),
    };
    Some(Ints {
        lo,
        hi,
        null,
        unsigned,
    })
}

impl Rule {
    /// For `EXPLAIN`: the columns of `def` (positions) whose values tell
    /// this partitioning's partitions apart, in order; empty when no
    /// condition can narrow it: `KEY` (the servers' own hash), or an
    /// expression over more than one column.
    pub(crate) fn prune_columns(&self, def: &TableDef) -> Vec<usize> {
        if self.spec.method == Method::Key {
            return Vec::new();
        }
        if self.spec.columns {
            return self.cols.clone();
        }
        let mut names = Vec::new();
        if let Some(e) = &self.spec.expr {
            super::define::expr::columns(e, &mut names);
        }
        names.dedup_by(|a, b| a.eq_ignore_ascii_case(b));
        match names.as_slice() {
            [one] => def.column(one).into_iter().collect(),
            _ => Vec::new(),
        }
    }

    /// For `EXPLAIN`: the partitions (positions, in order) holding the
    /// rows whose [`Rule::prune_columns`] values lie in `ranges` (`None`:
    /// any row), as both servers prune them (black-box, `mysql:8.4` and
    /// `mariadb:11.8`):
    ///
    /// ```text
    /// a value of every column        its row's partition (none: no partition takes it)
    /// RANGE / LIST of a bare column  the partitions holding a value of the interval
    /// RANGE COLUMNS                  the partitions whose bounds the interval meets
    /// otherwise                      each integer of an interval of at most 32, placed
    /// anything else (KEY, wider)     every partition
    /// ```
    pub(crate) fn prune(
        &self,
        def: &TableDef,
        ranges: Option<&[KeyRange]>,
        a: &Args<'_>,
    ) -> Vec<usize> {
        let n = self.spec.parts.len();
        let cols = self.prune_columns(def);
        let (Some(ranges), false) = (ranges, cols.is_empty()) else {
            return (0..n).collect();
        };
        let mut hit = vec![false; n];
        for r in ranges {
            let Some(parts) = self.prune_range(def, &cols, r, a) else {
                return (0..n).collect();
            };
            for p in parts {
                if let Some(h) = hit.get_mut(p) {
                    *h = true;
                }
            }
        }
        (0..n).filter(|&i| hit[i]).collect()
    }

    /// The partitions of one range; `None`: any partition.
    fn prune_range(
        &self,
        def: &TableDef,
        cols: &[usize],
        r: &KeyRange,
        a: &Args<'_>,
    ) -> Option<Vec<usize>> {
        if let (Bound::Included(lo), Bound::Included(hi)) = (&r.start, &r.end)
            && lo.len() == cols.len()
            && lo == hi
        {
            return self.place_values(def, cols, lo, a);
        }
        if self.spec.columns {
            return (self.spec.method == Method::Range).then(|| self.columns_met(def, r, a));
        }
        let iv = ints(r)?;
        let bare = matches!(&self.spec.expr, Some(super::define::expr::E::Col(_)));
        let n = self.spec.parts.len();
        if bare && self.spec.method == Method::Range {
            let lo = iv.lo.unwrap_or(i128::MIN);
            let hi = iv.hi.unwrap_or(i128::MAX);
            let mut below = i128::MIN;
            let mut out = Vec::new();
            for (i, p) in self.spec.parts.iter().enumerate() {
                let upper = match &p.values {
                    Values::LessThan(b) => match b.first() {
                        Some(Lit::Int(h)) => i128::from(*h),
                        _ => i128::MAX,
                    },
                    _ => return None,
                };
                // NULL goes to the first partition.
                if (lo < upper && hi >= below && lo <= hi) || (iv.null && i == 0) {
                    out.push(i);
                }
                below = upper;
            }
            return Some(out);
        }
        if bare && self.spec.method == Method::List {
            let lo = iv.lo.unwrap_or(i128::MIN);
            let hi = iv.hi.unwrap_or(i128::MAX);
            let held = |l: &Lit| match l {
                Lit::Int(v) => (lo..=hi).contains(&i128::from(*v)),
                Lit::Null => iv.null,
                _ => false,
            };
            return Some(
                (0..n)
                    .filter(|&i| {
                        matches!(&self.spec.parts[i].values,
                            Values::In(items) if items.iter().any(|t| t.first().is_some_and(held)))
                    })
                    .collect(),
            );
        }
        // One at a time, as both servers walk a short interval.
        let (Some(lo), Some(hi)) = (iv.lo, iv.hi) else {
            return None;
        };
        if hi.saturating_sub(lo) >= WALK {
            return None;
        }
        let mut out = Vec::new();
        if iv.null {
            out.extend(self.place_values(def, cols, &[Datum::Null], a)?);
        }
        for v in lo..=hi {
            let d = if iv.unsigned {
                Datum::UInt(u64::try_from(v).ok()?)
            } else {
                Datum::Int(i64::try_from(v).ok()?)
            };
            out.extend(self.place_values(def, cols, &[d], a)?);
        }
        Some(out)
    }

    /// The partition of a row whose `cols` hold `vals` (the rest `NULL`);
    /// `None` when it can't be told (`KEY`, an expression's error).
    fn place_values(
        &self,
        def: &TableDef,
        cols: &[usize],
        vals: &[Datum],
        a: &Args<'_>,
    ) -> Option<Vec<usize>> {
        let mut row = vec![
            Datum::Null;
            def.columns
                .len()
                .max(cols.iter().max().map_or(0, |m| m + 1))
        ];
        for (&c, v) in cols.iter().zip(vals) {
            row[c] = v.clone();
        }
        match self.place(def, &row, a).ok()? {
            Placed::In(i) => Some(vec![i]),
            Placed::Nowhere(_) => Some(Vec::new()),
            Placed::Unknown => None,
        }
    }

    /// `RANGE COLUMNS`: the partitions whose bounds `r` meets. A
    /// partition holds the rows from its predecessor's bound (its own
    /// lower bound, included) to its own (excluded), compared column by
    /// column; `r`'s ends are prefixes of the columns.
    fn columns_met(&self, def: &TableDef, r: &KeyRange, a: &Args<'_>) -> Vec<usize> {
        // Whether every row up to `end` sorts before `lower`.
        let below = |end: &Bound<Vec<Datum>>, lower: &[Lit]| -> bool {
            let (Bound::Included(v) | Bound::Excluded(v)) = end else {
                return false;
            };
            for (j, d) in v.iter().enumerate() {
                let Some(l) = lower.get(j) else { return false };
                match Self::cmp(def, self.cols.get(j).copied().unwrap_or(0), d, l, a) {
                    Some(Ordering::Less) => return true,
                    Some(Ordering::Equal) => {}
                    _ => return false,
                }
            }
            matches!(end, Bound::Excluded(_)) && v.len() == lower.len()
        };
        // Whether every row from `start` sorts at or after `upper`.
        let above = |start: &Bound<Vec<Datum>>, upper: &[Lit]| -> bool {
            let (Bound::Included(v) | Bound::Excluded(v)) = start else {
                return false;
            };
            for (j, d) in v.iter().enumerate() {
                let Some(u) = upper.get(j) else { return false };
                match Self::cmp(def, self.cols.get(j).copied().unwrap_or(0), d, u, a) {
                    Some(Ordering::Greater) => return true,
                    Some(Ordering::Equal) => {}
                    _ => return false,
                }
            }
            v.len() == upper.len()
        };
        let mut lower: Option<&[Lit]> = None;
        let mut out = Vec::new();
        for (i, p) in self.spec.parts.iter().enumerate() {
            let Values::LessThan(upper) = &p.values else {
                return (0..self.spec.parts.len()).collect();
            };
            if !lower.is_some_and(|l| below(&r.end, l)) && !above(&r.start, upper) {
                out.push(i);
            }
            lower = Some(upper);
        }
        out
    }
}

/// 1526 for a row no partition takes.
pub(crate) fn nowhere(value: &str) -> SprigError {
    SprigError::standard(
        1526,
        *b"HY000",
        format!("Table has no partition for value {value}"),
    )
}

/// 1748 for a row outside a statement's `PARTITION (...)`.
pub(crate) fn not_selected() -> SprigError {
    SprigError::standard(
        1748,
        *b"HY000",
        "Found a row not matching the given partition set",
    )
}

/// The partition checks of a row version written to `def` (object
/// `object`): 1526 when no partition takes it, 1748 when the statement's
/// `PARTITION (...)` doesn't name its partition.
///
/// # Errors
/// As above; the expression's.
pub(crate) fn check_row(def: &TableDef, row: &[Datum], a: &Args<'_>) -> Result<()> {
    let Some(rule) = &def.partition else {
        return Ok(());
    };
    let placed = rule.place(def, row, a)?;
    if let Placed::Nowhere(v) = &placed {
        return Err(nowhere(v));
    }
    let object = u32::try_from(def.object.0).unwrap_or(u32::MAX);
    let selected = SELECTED
        .try_with(|(o, parts)| (*o == object).then(|| parts.clone()))
        .ok()
        .flatten();
    if let (Some(parts), Placed::In(i)) = (selected, &placed)
        && !parts.contains(i)
    {
        return Err(not_selected());
    }
    Ok(())
}

fn lit_sql(l: &Lit) -> String {
    match l {
        Lit::Int(n) => n.to_string(),
        Lit::Str(s) => super::define::expr::quote_str(s),
        Lit::Null | Lit::Max => "NULL".into(),
    }
}

/// `(a, b)` of `items`, or the item alone.
fn tuple_sql(items: &[String]) -> String {
    if items.len() == 1 {
        items[0].clone()
    } else {
        format!("({})", items.join(", "))
    }
}

/// `(c..) < (v..)` for a `RANGE COLUMNS` bound with `MAXVALUE` at its
/// first such column cut there (`None`: no upper bound).
fn below(cols: &[String], bound: &[Lit]) -> Option<String> {
    let cut = bound
        .iter()
        .position(|l| *l == Lit::Max)
        .unwrap_or(bound.len());
    if cut == 0 {
        return None;
    }
    let c = tuple_sql(&cols[..cut]);
    let v = tuple_sql(&bound[..cut].iter().map(lit_sql).collect::<Vec<_>>());
    Some(if cut < bound.len() {
        format!("{c} <= {v}")
    } else {
        format!("{c} < {v}")
    })
}

/// SQL text true for exactly the rows of partitions `which` of `spec`, over
/// the table's columns unqualified; `None` for `KEY` partitioning, whose
/// hash isn't known here.
#[allow(clippy::too_many_lines)] // one arm per method
pub(crate) fn condition(spec: &Spec, which: &[usize]) -> Option<String> {
    use super::define::expr::{print, quote_name};
    let n = spec.parts.len();
    // `MOD` as `%`: the statement this goes into reads only `%` (SE2530).
    let e = spec
        .expr
        .as_ref()
        .map(|x| format!("({})", super::table::mod_operator(&print(x))));
    let cols: Vec<String> = spec.cols.iter().map(|c| quote_name(c)).collect();
    let mut ors = Vec::new();
    for &i in which {
        let part = spec.parts.get(i)?;
        let c = match (spec.method, spec.columns, &part.values) {
            (Method::Hash, _, _) => {
                let e = e.clone()?;
                let v = format!("IFNULL({e}, 0)");
                if spec.linear {
                    let mut pow = (n.max(1) as u64).next_power_of_two();
                    let mut x = format!("({v} & {})", pow - 1);
                    while pow > 1 {
                        pow >>= 1;
                        x = format!("IF({x} >= {n}, {x} & {}, {x})", pow.saturating_sub(1));
                    }
                    format!("{x} = {i}")
                } else {
                    // NULL hashes as the smallest BIGINT.
                    let null = (1u64 << 63) % (n.max(1) as u64);
                    format!("IF({e} IS NULL, {null}, MOD(ABS({e}), {n})) = {i}")
                }
            }
            (Method::Range, false, Values::LessThan(hi)) => {
                let e = e.clone()?;
                let upper = match hi.first() {
                    Some(Lit::Int(h)) => Some(format!("{e} < {h}")),
                    _ => None,
                };
                let lower = match i.checked_sub(1).map(|k| &spec.parts[k].values) {
                    Some(Values::LessThan(lo)) => match lo.first() {
                        Some(Lit::Int(l)) => Some(format!("{e} >= {l}")),
                        _ => None,
                    },
                    _ => None,
                };
                match (lower, upper) {
                    (None, Some(u)) => format!("({e} IS NULL OR {u})"),
                    (None, None) => "1".to_owned(),
                    (Some(l), Some(u)) => format!("({l} AND {u})"),
                    (Some(l), None) => l,
                }
            }
            (Method::List, false, Values::In(items)) => {
                let e = e.clone()?;
                let vals: Vec<String> = items
                    .iter()
                    .filter_map(|t| t.first())
                    .filter(|l| **l != Lit::Null)
                    .map(lit_sql)
                    .collect();
                let null = items.iter().any(|t| t.first() == Some(&Lit::Null));
                let mut parts = Vec::new();
                if !vals.is_empty() {
                    parts.push(format!("{e} IN ({})", vals.join(", ")));
                }
                if null {
                    parts.push(format!("{e} IS NULL"));
                }
                if parts.is_empty() {
                    "0".to_owned()
                } else {
                    format!("({})", parts.join(" OR "))
                }
            }
            (Method::Range, true, Values::LessThan(hi)) => {
                let upper = below(&cols, hi);
                let lower = match i.checked_sub(1).map(|k| &spec.parts[k].values) {
                    Some(Values::LessThan(lo)) => below(&cols, lo).map(|b| format!("NOT ({b})")),
                    _ => None,
                };
                let nulls = cols
                    .iter()
                    .map(|c| format!("{c} IS NULL"))
                    .collect::<Vec<_>>()
                    .join(" OR ");
                match (lower, upper) {
                    (None, Some(u)) => format!("({u} OR {nulls})"),
                    (None, None) => "1".to_owned(),
                    (Some(l), Some(u)) => format!("({l} AND {u})"),
                    (Some(l), None) => l,
                }
            }
            (Method::List, true, Values::In(items)) => {
                let c = tuple_sql(&cols);
                let mut alts = Vec::new();
                for t in items {
                    if t.contains(&Lit::Null) {
                        let eq: Vec<String> = cols
                            .iter()
                            .zip(t)
                            .map(|(c, l)| match l {
                                Lit::Null => format!("{c} IS NULL"),
                                l => format!("{c} = {}", lit_sql(l)),
                            })
                            .collect();
                        alts.push(format!("({})", eq.join(" AND ")));
                    } else {
                        alts.push(format!(
                            "{c} = {}",
                            tuple_sql(&t.iter().map(lit_sql).collect::<Vec<_>>())
                        ));
                    }
                }
                if alts.is_empty() {
                    "0".to_owned()
                } else {
                    format!("({})", alts.join(" OR "))
                }
            }
            _ => return None,
        };
        ors.push(c);
    }
    Some(if ors.is_empty() {
        "0".to_owned()
    } else {
        format!("({})", ors.join(" OR "))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprig_common::ids::{DbId, ObjectId};

    /// A table `t (id INT, k INT, s VARCHAR(5))` partitioned by `by`.
    fn rule_of(by: &str) -> (std::sync::Arc<TableDef>, std::sync::Arc<Rule>) {
        let sql = format!(
            "CREATE TABLE `t` (\n  `id` int(11) DEFAULT NULL,\n  `k` int(11) DEFAULT NULL,\n               `s` varchar(5) DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n {by}"
        );
        let def = super::super::table::parse(ObjectId(3), 1, DbId(1), &sql).unwrap();
        let rule = def.partition.clone().expect("partitioned");
        (def, rule)
    }

    fn args() -> Args<'static> {
        Args {
            params: &[],
            param_bytes: &[],
            env: super::super::assign::Env::STRICT,
            now: std::sync::OnceLock::new(),
            conds: expr::Conds::default(),
        }
    }

    fn int(v: i64) -> Vec<Datum> {
        vec![Datum::Int(v)]
    }

    fn pt(v: i64) -> KeyRange {
        KeyRange::point(int(v))
    }

    fn iv(lo: Bound<Vec<Datum>>, hi: Bound<Vec<Datum>>) -> KeyRange {
        KeyRange { start: lo, end: hi }
    }

    /// The partitions' names `ranges` prune to.
    fn names(by: &str, ranges: Option<&[KeyRange]>) -> Vec<String> {
        let (def, rule) = rule_of(by);
        rule.prune(&def, ranges, &args())
            .into_iter()
            .map(|i| rule.spec.parts[i].name.clone())
            .collect()
    }

    use Bound::{Excluded as X, Included as I, Unbounded as U};

    #[test]
    fn explain_prunes_as_both_servers() {
        // Each against mysql:8.4 and mariadb:11.8 (EXPLAIN [PARTITIONS]).
        let hash = "PARTITION BY HASH (id) PARTITIONS 4";
        assert_eq!(names(hash, None), ["p0", "p1", "p2", "p3"]);
        assert_eq!(names(hash, Some(&[pt(6)])), ["p2"]);
        assert_eq!(names(hash, Some(&[pt(1), pt(5), pt(9), pt(13)])), ["p1"]);
        // A short interval is walked: BETWEEN 3 AND 5; `> 2 AND < 6`.
        assert_eq!(
            names(hash, Some(&[iv(I(int(3)), I(int(5)))])),
            ["p0", "p1", "p3"]
        );
        assert_eq!(
            names(hash, Some(&[iv(X(int(2)), X(int(6)))])),
            ["p0", "p1", "p3"]
        );
        // An open one isn't.
        assert_eq!(
            names(hash, Some(&[iv(X(int(98)), U)])),
            ["p0", "p1", "p2", "p3"]
        );
        // NULL hashes to 0.
        assert_eq!(
            names(hash, Some(&[KeyRange::point(vec![Datum::Null])])),
            ["p0"]
        );
        // HASH (id DIV 40): 32 integers walked, 33 not.
        let div = "PARTITION BY HASH (id DIV 40) PARTITIONS 3";
        assert_eq!(names(div, Some(&[iv(I(int(40)), I(int(71)))])), ["p1"]);
        assert_eq!(
            names(div, Some(&[iv(I(int(40)), I(int(72)))])),
            ["p0", "p1", "p2"]
        );
        assert_eq!(names(div, Some(&[pt(15)])), ["p0"]);
        let range = "PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10),                      PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN MAXVALUE)";
        assert_eq!(
            names(range, Some(&[iv(X(vec![Datum::Null]), X(int(10)))])),
            ["p0"]
        );
        assert_eq!(
            names(range, Some(&[iv(X(vec![Datum::Null]), I(int(10)))])),
            ["p0", "p1"]
        );
        assert_eq!(
            names(range, Some(&[iv(I(int(5)), I(int(50)))])),
            ["p0", "p1"]
        );
        assert_eq!(names(range, Some(&[iv(X(int(150)), U)])), ["p2"]);
        assert_eq!(names(range, Some(&[pt(5), pt(500)])), ["p0", "p2"]);
        assert_eq!(names(range, Some(&[pt(50)])), ["p1"]);
        // RANGE of an expression: only walked.
        let rexpr = "PARTITION BY RANGE (id DIV 10) (PARTITION a VALUES LESS THAN (2),                      PARTITION b VALUES LESS THAN (5), PARTITION c VALUES LESS THAN MAXVALUE)";
        assert_eq!(
            names(rexpr, Some(&[iv(X(vec![Datum::Null]), X(int(15)))])),
            ["a", "b", "c"]
        );
        assert_eq!(names(rexpr, Some(&[pt(30)])), ["b"]);
        let list =
            "PARTITION BY LIST (id) (PARTITION a VALUES IN (1,2,3), PARTITION b VALUES IN (4,5,6))";
        assert_eq!(
            names(list, Some(&[iv(X(vec![Datum::Null]), X(int(3)))])),
            ["a"]
        );
        assert_eq!(names(list, Some(&[iv(I(int(2)), I(int(5)))])), ["a", "b"]);
        assert_eq!(names(list, Some(&[iv(X(int(4)), U)])), ["b"]);
        assert_eq!(names(list, Some(&[pt(5)])), ["b"]);
        assert!(names(list, Some(&[pt(9)])).is_empty());
        let lexpr = "PARTITION BY LIST (id DIV 2) (PARTITION x VALUES IN (0, 1), \
                     PARTITION y VALUES IN (2), PARTITION z VALUES IN (3))";
        assert_eq!(names(lexpr, Some(&[iv(I(int(3)), I(int(4)))])), ["x", "y"]);
        assert_eq!(names(lexpr, Some(&[iv(X(int(3)), U)])), ["x", "y", "z"]);
        // RANGE COLUMNS: a prefix of the columns meets the bounds.
        let rc = "PARTITION BY RANGE COLUMNS (id, s) (PARTITION q0 VALUES LESS THAN (10, 'm'),                   PARTITION q1 VALUES LESS THAN (20, MAXVALUE),                   PARTITION q2 VALUES LESS THAN (MAXVALUE, MAXVALUE))";
        assert_eq!(names(rc, Some(&[pt(15)])), ["q1"]);
        assert_eq!(names(rc, Some(&[pt(10)])), ["q0", "q1"]);
        assert_eq!(
            names(rc, Some(&[iv(X(vec![Datum::Null]), X(int(5)))])),
            ["q0"]
        );
        assert_eq!(names(rc, Some(&[iv(X(int(25)), U)])), ["q2"]);
        assert_eq!(names(rc, Some(&[iv(I(int(10)), I(int(12)))])), ["q0", "q1"]);
        // KEY: the servers' own hash, not known here: every partition.
        let key = "PARTITION BY KEY (id) PARTITIONS 3";
        assert_eq!(names(key, Some(&[pt(2)])), ["p0", "p1", "p2"]);
        let (def, rule) = rule_of(key);
        assert!(rule.prune_columns(&def).is_empty());
        let (def, rule) = rule_of(rc);
        assert_eq!(rule.prune_columns(&def), [0, 2]);
    }

    /// SE2530: `MOD` (and `%`, printed `MOD`) places rows by the
    /// remainder; it placed them by the left operand. Each against
    /// mysql:8.4 and mariadb:11.8 (target/delegate/partmod/probe).
    #[test]
    fn mod_places_rows_by_the_remainder() {
        let place = |by: &str, v: i64| {
            let (def, rule) = rule_of(by);
            rule.place(&def, &[Datum::Int(v), Datum::Null, Datum::Null], &args())
                .unwrap()
        };
        let list = "PARTITION BY LIST (id MOD 3) (PARTITION x VALUES IN (0), \
                    PARTITION y VALUES IN (1), PARTITION z VALUES IN (2))";
        assert_eq!(place(list, 3), Placed::In(0));
        assert_eq!(place(list, 4), Placed::In(1));
        assert_eq!(place(list, 5), Placed::In(2));
        assert_eq!(place(list, -3), Placed::In(0));
        assert_eq!(place(list, -4), Placed::Nowhere("-1".into()));
        let hash = "PARTITION BY HASH (id MOD 7) PARTITIONS 4";
        let got: Vec<Placed> = [1, 5, 9, 10, 13, 20, -6]
            .iter()
            .map(|&v| place(hash, v))
            .collect();
        assert_eq!(got, [1, 1, 2, 3, 2, 2, 2].map(Placed::In).to_vec());
        let pct = "PARTITION BY HASH (id % 5) PARTITIONS 3";
        let got: Vec<Placed> = [1, 4, 7, 8, 14].iter().map(|&v| place(pct, v)).collect();
        assert_eq!(got, [1, 1, 2, 0, 1].map(Placed::In).to_vec());
        let range = "PARTITION BY RANGE (id MOD 10) (PARTITION a VALUES LESS THAN (5), \
                     PARTITION b VALUES LESS THAN (10))";
        assert_eq!(place(range, 15), Placed::In(1));
        assert_eq!(place(range, 28), Placed::In(1));
        assert_eq!(place(range, 3), Placed::In(0));
        // Precedence: `id MOD 4 + 1` is `(id MOD 4) + 1`; `MOD 5 MOD 3`
        // goes left to right.
        let ne = "PARTITION BY LIST (id MOD 4 + 1) (PARTITION a VALUES IN (1, 2), \
                  PARTITION b VALUES IN (3, 4))";
        let got: Vec<Placed> = [1, 2, 3, 4].iter().map(|&v| place(ne, v)).collect();
        assert_eq!(got, [0, 1, 1, 0].map(Placed::In).to_vec());
        let n2 = "PARTITION BY HASH (id MOD 5 MOD 3) PARTITIONS 3";
        let got: Vec<Placed> = [4, 9, 13].iter().map(|&v| place(n2, v)).collect();
        assert_eq!(got, [1, 1, 0].map(Placed::In).to_vec());
    }

    /// SE2530: `EXPLAIN`'s partitions (and so `PARTITION (p)`'s rows) of a
    /// `MOD` table, as both servers list them.
    #[test]
    fn explain_prunes_a_mod_table_as_both_servers() {
        let list = "PARTITION BY LIST (id MOD 3) (PARTITION x VALUES IN (0), \
                    PARTITION y VALUES IN (1), PARTITION z VALUES IN (2))";
        assert_eq!(names(list, Some(&[pt(4)])), ["y"]);
        assert_eq!(names(list, Some(&[pt(3), pt(5)])), ["x", "z"]);
        assert_eq!(names(list, Some(&[iv(I(int(6)), I(int(7)))])), ["x", "y"]);
        let hash = "PARTITION BY HASH (id MOD 7) PARTITIONS 4";
        assert_eq!(names(hash, Some(&[pt(13)])), ["p2"]);
        let range = "PARTITION BY RANGE (id MOD 10) (PARTITION a VALUES LESS THAN (5), \
                     PARTITION b VALUES LESS THAN (10))";
        assert_eq!(names(range, Some(&[pt(15)])), ["b"]);
    }

    /// SE2530: `PARTITION (p)` of a `MOD` table names its rows by a
    /// condition the statement reader takes (`MOD` was 39960 there).
    #[test]
    fn a_mod_partitions_condition_reads_as_a_statement() {
        let (_, rule) = rule_of(
            "PARTITION BY LIST (id MOD 3) (PARTITION x VALUES IN (0), \
             PARTITION y VALUES IN (1), PARTITION z VALUES IN (2))",
        );
        let c = condition(&rule.spec, &[0, 2]).unwrap();
        assert_eq!(c, "(((`id` % 3) IN (0)) OR ((`id` % 3) IN (2)))");
        let (_, rule) = rule_of("PARTITION BY HASH (id MOD 7) PARTITIONS 4");
        let c = condition(&rule.spec, &[1]).unwrap();
        assert!(!c.contains(" MOD "), "{c}");
        assert_eq!(
            c,
            "(IF((`id` % 7) IS NULL, 0, MOD(ABS((`id` % 7)), 4)) = 1)"
        );
    }

    #[test]
    fn linear_hash_follows_the_documented_algorithm() {
        let got: Vec<u64> = [0, 1, 2, 3, 4, 5, 6, 7, 13, -7]
            .iter()
            .map(|&v| linear(v, 6))
            .collect();
        assert_eq!(got, [0, 1, 2, 3, 4, 5, 2, 3, 5, 1]);
    }
}
