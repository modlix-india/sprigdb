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

use super::define::partition::{Lit, Method, Spec, Values, as_function, unsigned_expr, wrap64};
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
    /// The partitioning, its values as its function compares them
    /// ([`as_function`]: a signed function's bound above `i64::MAX`
    /// wraps).
    pub spec: Spec,
    /// The expression of `RANGE`, `LIST` and `HASH`.
    pub expr: Option<CExpr>,
    /// The columns of `COLUMNS` partitioning (positions in the table).
    pub cols: Vec<usize>,
    /// The function gives unsigned values ([`unsigned_expr`]).
    pub unsigned: bool,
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

/// The servers' integer of a value; an unsigned one above `i64::MAX`
/// stays itself (SE2626: it was taken as its wrapped signed value, so
/// `RANGE (u)` put 9223372036854775808 in the first partition).
#[allow(clippy::cast_possible_truncation)] // the servers' integer of a value
fn int_of(d: &Datum) -> Option<i128> {
    match d {
        Datum::Int(v) => Some(i128::from(*v)),
        Datum::UInt(v) | Datum::Bit(v) => Some(i128::from(*v)),
        Datum::Year(y) => Some(i128::from(*y)),
        Datum::Double(f) => Some(i128::from(f.round() as i64)),
        Datum::Float(f) => Some(i128::from(f.round() as i64)),
        Datum::Decimal(d) => d
            .to_string()
            .parse::<f64>()
            .ok()
            .map(|f| i128::from(f.round() as i64)),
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
    pub(crate) fn new(spec: &Spec, expr: Option<CExpr>, def: &TableDef) -> Self {
        let cols = if spec.columns {
            spec.cols.iter().filter_map(|c| def.column(c)).collect()
        } else {
            Vec::new()
        };
        let unsigned = spec.expr.as_ref().is_some_and(|e| {
            unsigned_expr(e, &|c| {
                def.column(c)
                    .and_then(|i| def.columns.get(i))
                    .is_some_and(|col| col.unsigned)
            })
        });
        let spec = as_function(spec, unsigned);
        Self {
            spec,
            expr,
            cols,
            unsigned,
        }
    }

    /// The value the partitioning expression gives `row` (`None`: NULL).
    fn value(&self, row: &[Datum], a: &Args<'_>) -> Result<Option<i128>> {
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
                // NULL hashes as the smallest BIGINT, as the servers place
                // it; the servers hash an unsigned value above `i64::MAX`
                // as its wrapped signed value (black-box, SE2626).
                let v = self.value(row, a)?.map_or(i64::MIN, wrap64);
                let k = if self.spec.linear {
                    linear(v, n as u64)
                } else {
                    v.unsigned_abs() % (n.max(1) as u64)
                };
                Ok(Placed::In(usize::try_from(k).unwrap_or(0)))
            }
            Method::Range | Method::List => Ok(self.place_value(self.value(row, a)?)),
        }
    }

    /// Where a `RANGE` or `LIST` function's value `v` goes (`None`: NULL).
    fn place_value(&self, v: Option<i128>) -> Placed {
        if self.spec.method == Method::Range {
            let Some(v) = v else {
                return Placed::In(0);
            };
            for (i, p) in self.spec.parts.iter().enumerate() {
                if let Values::LessThan(b) = &p.values {
                    match b.first() {
                        Some(Lit::Max) => return Placed::In(i),
                        Some(Lit::Int(hi)) if v < *hi => return Placed::In(i),
                        _ => {}
                    }
                }
            }
            return Placed::Nowhere(v.to_string());
        }
        let want = v.map_or(Lit::Null, Lit::Int);
        for (i, p) in self.spec.parts.iter().enumerate() {
            if let Values::In(items) = &p.values
                && items.iter().any(|t| t.first() == Some(&want))
            {
                return Placed::In(i);
            }
        }
        Placed::Nowhere(v.map_or_else(|| "NULL".to_owned(), |x| x.to_string()))
    }

    /// Where a stored `row` is (SE2653): where [`Rule::place`] puts it;
    /// else, for an unsigned function's value above `i64::MAX` that no
    /// partition takes, where builds before SE2626 put it: by its wrapped
    /// signed value. Those builds took such rows (the servers answer 1526),
    /// so `PARTITION (p)`, `DROP` / `TRUNCATE PARTITION` and the counts
    /// find them there; a new value is judged by [`Rule::place`] alone.
    ///
    /// # Errors
    /// The expression's.
    pub(crate) fn place_stored(
        &self,
        def: &TableDef,
        row: &[Datum],
        a: &Args<'_>,
    ) -> Result<Placed> {
        let placed = self.place(def, row, a)?;
        if !matches!(placed, Placed::Nowhere(_)) || !self.wraps_stored() {
            return Ok(placed);
        }
        match self.value(row, a)? {
            Some(v) if v > i128::from(i64::MAX) => {
                match self.place_value(Some(i128::from(wrap64(v)))) {
                    Placed::In(i) => Ok(Placed::In(i)),
                    _ => Ok(placed),
                }
            }
            _ => Ok(placed),
        }
    }

    /// Whether rows builds before SE2626 placed by a wrapped value can be
    /// stored under this rule: an unsigned `RANGE` or `LIST` function.
    fn wraps_stored(&self) -> bool {
        self.unsigned
            && !self.spec.columns
            && matches!(self.spec.method, Method::Range | Method::List)
    }

    /// Row value `d` of column `c` against literal `l`.
    fn cmp(def: &TableDef, c: usize, d: &Datum, l: &Lit, a: &Args<'_>) -> Option<Ordering> {
        let lit = match l {
            Lit::Int(v) => match i64::try_from(*v) {
                Ok(i) => Datum::Int(i),
                Err(_) => Datum::UInt(u64::try_from(*v).unwrap_or(u64::MAX)),
            },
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
                        Some(Lit::Int(h)) => *h,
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
                Lit::Int(v) => (lo..=hi).contains(v),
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
            // Equal on every column `end` has: the rows stay below when
            // `end` is excluded (their prefix is below the bound's), or
            // when the bound's next column is MAXVALUE, which no value
            // reaches (both servers, SE2625: `a = 20` doesn't meet a
            // partition from `(20, MAXVALUE)`).
            matches!(end, Bound::Excluded(_)) || lower.get(v.len()) == Some(&Lit::Max)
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
            // Equal on every column `start` has: every row is at or
            // after the bound when `start` holds all its columns, or is
            // excluded (`a > 10` is past `(10, 'm')`; SE2625).
            v.len() == upper.len() || matches!(start, Bound::Excluded(_))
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
/// `PARTITION (...)` doesn't name its partition. `old`: the version an
/// `UPDATE` replaces; one that keeps the function's value stays where it is
/// stored ([`Rule::place_stored`], SE2653).
///
/// # Errors
/// As above; the expression's.
pub(crate) fn check_row(
    def: &TableDef,
    row: &[Datum],
    old: Option<&[Datum]>,
    a: &Args<'_>,
) -> Result<()> {
    let Some(rule) = &def.partition else {
        return Ok(());
    };
    let mut placed = rule.place(def, row, a)?;
    if matches!(placed, Placed::Nowhere(_))
        && let Some(old) = old
        && rule.value(old, a)? == rule.value(row, a)?
    {
        placed = rule.place_stored(def, row, a)?;
    }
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
/// hash isn't known here. `stored` (an unsigned `RANGE` or `LIST`
/// function's rows as stored, SE2653): also the rows builds before SE2626
/// placed there by their wrapped value ([`Rule::place_stored`]); a new
/// layout's check judges rows by the values alone.
#[allow(clippy::too_many_lines)] // one arm per method
pub(crate) fn condition(spec: &Spec, which: &[usize], stored: bool) -> Option<String> {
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
                    // An unsigned value above `i64::MAX` by `MOD` (its low
                    // bits too): 3306's `&` doesn't take it (SE2626).
                    let mut x = format!(
                        "IF({v} > 9223372036854775807, MOD({v}, {pow}), {v} & {})",
                        pow - 1
                    );
                    while pow > 1 {
                        pow >>= 1;
                        x = format!("IF({x} >= {n}, {x} & {}, {x})", pow.saturating_sub(1));
                    }
                    format!("{x} = {i}")
                } else {
                    // NULL hashes as the smallest BIGINT; an unsigned value
                    // above `i64::MAX` as its wrapped signed value, whose
                    // absolute value is 2^64 less it (SE2626).
                    let null = (1u64 << 63) % (n.max(1) as u64);
                    format!(
                        "IF({e} IS NULL, {null}, MOD(IF({e} > 9223372036854775807, \
                         18446744073709551616 - {e}, ABS({e})), {n})) = {i}"
                    )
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
        if stored
            && !spec.columns
            && let Some(e) = &e
            && let Some(w) = wrapped_rows(spec, i, e)
        {
            ors.push(w);
        }
    }
    Some(if ors.is_empty() {
        "0".to_owned()
    } else {
        format!("({})", ors.join(" OR "))
    })
}

/// 2^64: an unsigned value above `i64::MAX` is its wrapped value plus this.
const TWO_64: i128 = 1 << 64;

/// SQL text true for the rows of partition `i` of `spec` (an unsigned
/// function `e`) that no partition takes by their value and that builds
/// before SE2626 placed in `i` by their wrapped value `e - 2^64`
/// ([`Rule::place_stored`]); `None` when there can be none.
fn wrapped_rows(spec: &Spec, i: usize, e: &str) -> Option<String> {
    let top = i128::from(i64::MAX) + 1;
    let max = i128::from(u64::MAX);
    match (&spec.method, &spec.parts.get(i)?.values) {
        (Method::Range, Values::LessThan(hi)) => {
            // Taken by no partition: at or above the last bound.
            let last = match spec.parts.last()?.values {
                Values::LessThan(ref b) => match b.first()? {
                    Lit::Int(l) => *l,
                    _ => return None,
                },
                _ => return None,
            };
            let hi = match hi.first()? {
                Lit::Int(h) => *h + TWO_64,
                _ => return None,
            };
            let lo = match i.checked_sub(1).map(|k| &spec.parts[k].values) {
                Some(Values::LessThan(b)) => match b.first()? {
                    Lit::Int(l) => *l + TWO_64,
                    _ => return None,
                },
                _ => i128::MIN,
            };
            let lo = lo.max(top).max(last);
            if lo > max || lo >= hi {
                return None;
            }
            Some(if hi > max {
                format!("{e} >= {lo}")
            } else {
                format!("({e} >= {lo} AND {e} < {hi})")
            })
        }
        (Method::List, Values::In(items)) => {
            let listed = |v: i128| {
                spec.parts.iter().any(|p| {
                    matches!(&p.values, Values::In(t) if t.iter().any(|x| x.first() == Some(&Lit::Int(v))))
                })
            };
            let vals: Vec<String> = items
                .iter()
                .filter_map(|t| match t.first() {
                    Some(Lit::Int(v)) if *v < 0 && *v >= i128::from(i64::MIN) => Some(*v + TWO_64),
                    _ => None,
                })
                .filter(|c| !listed(*c))
                .map(|c| c.to_string())
                .collect();
            (!vals.is_empty()).then(|| format!("{e} IN ({})", vals.join(", ")))
        }
        _ => None,
    }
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
        let c = condition(&rule.spec, &[0, 2], false).unwrap();
        assert_eq!(c, "(((`id` % 3) IN (0)) OR ((`id` % 3) IN (2)))");
        let (_, rule) = rule_of("PARTITION BY HASH (id MOD 7) PARTITIONS 4");
        let c = condition(&rule.spec, &[1], false).unwrap();
        assert!(!c.contains(" MOD "), "{c}");
        assert_eq!(
            c,
            "(IF((`id` % 7) IS NULL, 0, MOD(IF((`id` % 7) > 9223372036854775807, \
             18446744073709551616 - (`id` % 7), ABS((`id` % 7))), 4)) = 1)"
        );
    }

    /// SE2625 (review18 part A, explain2 low 1): `RANGE COLUMNS` lists
    /// exactly the partitions an interval on a prefix of the columns can
    /// reach, as both servers do (`EXPLAIN [PARTITIONS]`, `mysql:8.4` and
    /// `mariadb:11.8`, target/delegate/sqlprobe/probe): an interval ending
    /// on a bound's prefix, excluded, stops below it; one starting on it,
    /// excluded, starts past it; and no row reaches a bound whose next
    /// column is MAXVALUE.
    #[test]
    fn range_columns_prunes_at_a_bounds_prefix_as_both_servers() {
        let null = || X(vec![Datum::Null]);
        let rc = "PARTITION BY RANGE COLUMNS (id, s) (PARTITION q0 VALUES LESS THAN (10, 'm'), \
                  PARTITION q1 VALUES LESS THAN (20, MAXVALUE), \
                  PARTITION q2 VALUES LESS THAN (MAXVALUE, MAXVALUE))";
        for (r, want) in [
            (iv(null(), X(int(10))), &["q0"][..]),
            (iv(null(), I(int(10))), &["q0", "q1"]),
            (iv(X(int(10)), U), &["q1", "q2"]),
            (iv(I(int(10)), U), &["q0", "q1", "q2"]),
            (pt(10), &["q0", "q1"]),
            (pt(20), &["q1"]),
            (iv(null(), X(int(20))), &["q0", "q1"]),
            (iv(null(), I(int(20))), &["q0", "q1"]),
            (iv(X(int(20)), U), &["q2"]),
            (iv(I(int(20)), U), &["q1", "q2"]),
            (iv(I(int(10)), I(int(20))), &["q0", "q1"]),
            (iv(X(int(10)), X(int(20))), &["q1"]),
        ] {
            assert_eq!(names(rc, Some(std::slice::from_ref(&r))), want, "{r:?}");
        }
        // (id, k): (10, 5), (10, MAXVALUE), (20, 0), (MAXVALUE, MAXVALUE).
        let r2 = "PARTITION BY RANGE COLUMNS (id, k) (PARTITION q0 VALUES LESS THAN (10, 5), \
                  PARTITION q1 VALUES LESS THAN (10, MAXVALUE), \
                  PARTITION q2 VALUES LESS THAN (20, 0), \
                  PARTITION q3 VALUES LESS THAN (MAXVALUE, MAXVALUE))";
        let ik = |a: i64, b: i64| vec![Datum::Int(a), Datum::Int(b)];
        for (r, want) in [
            (iv(null(), X(int(10))), &["q0"][..]),
            (iv(null(), I(int(10))), &["q0", "q1"]),
            (iv(X(int(10)), U), &["q2", "q3"]),
            (iv(I(int(10)), U), &["q0", "q1", "q2", "q3"]),
            (pt(10), &["q0", "q1"]),
            (pt(20), &["q2", "q3"]),
            (iv(null(), X(int(20))), &["q0", "q1", "q2"]),
            (iv(null(), I(int(20))), &["q0", "q1", "q2", "q3"]),
            (iv(X(int(20)), U), &["q3"]),
            (iv(I(int(20)), U), &["q2", "q3"]),
            (pt(15), &["q2"]),
            // `id = 10 AND k < 5`, `id = 10 AND k >= 5`, `id = 20 AND k < 0`.
            (
                iv(X(vec![Datum::Int(10), Datum::Null]), X(ik(10, 5))),
                &["q0"],
            ),
            (iv(I(ik(10, 5)), I(int(10))), &["q1"]),
            (
                iv(X(vec![Datum::Int(20), Datum::Null]), X(ik(20, 0))),
                &["q2"],
            ),
            (iv(I(ik(20, 0)), I(int(20))), &["q3"]),
        ] {
            assert_eq!(names(r2, Some(std::slice::from_ref(&r))), want, "{r:?}");
        }
        // (id, k, s): (10, 10, 'j'), (10, 20, MAXVALUE), (20, MAXVALUE,
        // MAXVALUE), (MAXVALUE, MAXVALUE, MAXVALUE).
        let r3 = "PARTITION BY RANGE COLUMNS (id, k, s) (\
                  PARTITION q0 VALUES LESS THAN (10, 10, 'j'), \
                  PARTITION q1 VALUES LESS THAN (10, 20, MAXVALUE), \
                  PARTITION q2 VALUES LESS THAN (20, MAXVALUE, MAXVALUE), \
                  PARTITION q3 VALUES LESS THAN (MAXVALUE, MAXVALUE, MAXVALUE))";
        for (r, want) in [
            (iv(null(), X(int(10))), &["q0"][..]),
            (iv(null(), I(int(10))), &["q0", "q1", "q2"]),
            (iv(X(int(10)), U), &["q2", "q3"]),
            (pt(10), &["q0", "q1", "q2"]),
            (pt(20), &["q2"]),
            (KeyRange::point(ik(10, 10)), &["q0", "q1"]),
            (KeyRange::point(ik(10, 20)), &["q1"]),
            (
                iv(X(vec![Datum::Int(10), Datum::Null]), X(ik(10, 10))),
                &["q0"],
            ),
            (iv(X(ik(10, 20)), I(int(10))), &["q2"]),
            (iv(I(ik(10, 10)), I(ik(10, 20))), &["q0", "q1"]),
            (iv(I(int(20)), U), &["q2", "q3"]),
        ] {
            assert_eq!(names(r3, Some(std::slice::from_ref(&r))), want, "{r:?}");
        }
    }

    /// A rule over `u BIGINT UNSIGNED, s BIGINT` partitioned by `by`.
    fn wide_rule(by: &str) -> (std::sync::Arc<TableDef>, std::sync::Arc<Rule>) {
        let sql = format!(
            "CREATE TABLE `w` (\n  `u` bigint(20) unsigned DEFAULT NULL,\n  `s` bigint(20) \
             DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n {by}"
        );
        let def = super::super::table::parse(ObjectId(4), 1, DbId(1), &sql).unwrap();
        let rule = def.partition.clone().expect("partitioned");
        (def, rule)
    }

    /// SE2626 (review18 part A, explain2 low 3): `BIGINT UNSIGNED` values
    /// and bounds above `i64::MAX` place, prune and name their rows as
    /// both servers do (`mysql:8.4`, `mariadb:11.8`). A value above
    /// `i64::MAX` was taken as its wrapped signed value (the first
    /// partition), and such a bound was 1064.
    /// Where `rule` puts `row`: a partition's name, or `nowhere <value>`.
    fn placed(rule: &Rule, def: &TableDef, row: &[Datum]) -> String {
        match rule.place(def, row, &args()).unwrap() {
            Placed::In(i) => rule.spec.parts[i].name.clone(),
            Placed::Nowhere(v) => format!("nowhere {v}"),
            Placed::Unknown => "unknown".into(),
        }
    }

    /// A `wide_rule` row with `u` = `v`.
    fn u(v: u64) -> Vec<Datum> {
        vec![Datum::UInt(v), Datum::Null]
    }

    #[test]
    fn bigint_unsigned_rows_place_and_prune_across_the_i64_edge() {
        let place = |rule: &Rule, def: &TableDef, row: Vec<Datum>| placed(rule, def, &row);
        // RANGE (u): p0 < 2^63-1 <= p1 < 2^63 <= p2 < 10^19 <= p3 < 2^64-1 <= p4.
        let ub = "PARTITION BY RANGE (`u`) (PARTITION p0 VALUES LESS THAN (9223372036854775807), \
                  PARTITION p1 VALUES LESS THAN (9223372036854775808), \
                  PARTITION p2 VALUES LESS THAN (10000000000000000000), \
                  PARTITION p3 VALUES LESS THAN (18446744073709551615), \
                  PARTITION p4 VALUES LESS THAN MAXVALUE)";
        let (def, rule) = wide_rule(ub);
        for (v, want) in [
            (0, "p0"),
            (9_223_372_036_854_775_806, "p0"),
            (9_223_372_036_854_775_807, "p1"),
            (9_223_372_036_854_775_808, "p2"),
            (9_999_999_999_999_999_999, "p2"),
            (10_000_000_000_000_000_000, "p3"),
            (18_446_744_073_709_551_614, "p3"),
            (18_446_744_073_709_551_615, "p4"),
        ] {
            assert_eq!(place(&rule, &def, u(v)), want, "{v}");
        }
        let pu = |v: u64| vec![Datum::UInt(v)];
        let wide = |r: KeyRange| -> Vec<String> {
            rule.prune(&def, Some(&[r]), &args())
                .into_iter()
                .map(|i| rule.spec.parts[i].name.clone())
                .collect()
        };
        for (r, want) in [
            (KeyRange::point(pu(9_223_372_036_854_775_807)), &["p1"][..]),
            (KeyRange::point(pu(9_223_372_036_854_775_808)), &["p2"]),
            (KeyRange::point(pu(18_446_744_073_709_551_615)), &["p4"]),
            (
                iv(X(vec![Datum::Null]), X(pu(9_223_372_036_854_775_808))),
                &["p0", "p1"],
            ),
            (iv(X(pu(9_223_372_036_854_775_807)), U), &["p2", "p3", "p4"]),
            (
                iv(
                    I(pu(10_000_000_000_000_000_001)),
                    I(pu(11_000_000_000_000_000_000)),
                ),
                &["p3"],
            ),
            (iv(X(pu(10_000_000_000_000_000_000)), U), &["p3", "p4"]),
            (
                iv(
                    I(pu(9_223_372_036_854_775_807)),
                    I(pu(9_223_372_036_854_775_808)),
                ),
                &["p1", "p2"],
            ),
        ] {
            assert_eq!(wide(r.clone()), want, "{r:?}");
        }
        // `PARTITION (p)` of RANGE (u) names its rows by the bounds as
        // written.
        let (_, rule) = wide_rule(ub);
        assert_eq!(
            condition(&rule.spec, &[2], false).unwrap(),
            "(((`u`) >= 9223372036854775808 AND (`u`) < 10000000000000000000))"
        );
    }

    /// SE2652 (review21 L2): `-`, unary `+`, `ABS`, `CEILING`, `FLOOR` and
    /// `MOD(..)` of an unsigned value give unsigned values on both servers
    /// (black-box, target/delegate/fix21/probe): a bound above `i64::MAX`
    /// stays itself, so `u = 5` is in p0. Unary `-` is signed: its bound
    /// wraps to `i64::MIN`, and `u = 5` is in p1. Before, every function but
    /// `+ * DIV MOD` counted as signed, so `u - 1` put `u = 5` in p1.
    #[test]
    fn unsigned_functions_keep_bounds_above_i64_max_as_both_servers() {
        for (e, want) in [
            ("`u` - 1", "p0"),
            ("`u` - `s`", "p0"),
            ("+`u`", "p0"),
            ("abs(`u`)", "p0"),
            ("ceiling(`u`)", "p0"),
            ("floor(`u`)", "p0"),
            ("abs(`u`) - 1", "p0"),
            ("mod(`u`, 7)", "p0"),
            ("(`u` - 1) * 2", "p0"),
            ("-`u`", "p1"),
            ("abs(-`u`)", "p1"),
            ("`s` - 1", "p1"),
        ] {
            let (def, rule) = wide_rule(&format!(
                "PARTITION BY RANGE ({e}) (PARTITION p0 VALUES LESS THAN (9223372036854775808), \
                 PARTITION p1 VALUES LESS THAN MAXVALUE)"
            ));
            let row = vec![Datum::UInt(5), Datum::Int(1)];
            assert_eq!(placed(&rule, &def, &row), want, "RANGE ({e}), u = 5");
        }
    }

    /// SE2626: lists, unsigned expressions and hashes of `BIGINT UNSIGNED`
    /// values above `i64::MAX`, and a signed function's bound above it, as
    /// both servers place them.
    #[test]
    fn unsigned_lists_hashes_and_signed_wraps_place_as_both_servers() {
        let place = |rule: &Rule, def: &TableDef, row: Vec<Datum>| placed(rule, def, &row);
        let s = |v: i64| vec![Datum::Null, Datum::Int(v)];
        // Bounds under i64::MAX, rows above it (both servers: p1).
        let (def, rule) = wide_rule(
            "PARTITION BY RANGE (`u`) (PARTITION p0 VALUES LESS THAN (100), \
             PARTITION p1 VALUES LESS THAN MAXVALUE)",
        );
        assert_eq!(place(&rule, &def, u(9_223_372_036_854_775_808)), "p1");
        assert_eq!(place(&rule, &def, u(18_446_744_073_709_551_615)), "p1");
        // No MAXVALUE: 1526 names the value as it is.
        let (def, rule) = wide_rule(
            "PARTITION BY RANGE (`u`) (PARTITION p0 VALUES LESS THAN (10000000000000000000), \
             PARTITION p1 VALUES LESS THAN (18446744073709551615))",
        );
        assert_eq!(
            place(&rule, &def, u(18_446_744_073_709_551_615)),
            "nowhere 18446744073709551615"
        );
        // LIST (u) and an unsigned expression (u DIV 1).
        let (def, rule) = wide_rule(
            "PARTITION BY LIST (`u`) (PARTITION p0 VALUES IN (1,9223372036854775808), \
             PARTITION p1 VALUES IN (18446744073709551615,9223372036854775807))",
        );
        assert_eq!(place(&rule, &def, u(9_223_372_036_854_775_808)), "p0");
        assert_eq!(place(&rule, &def, u(18_446_744_073_709_551_615)), "p1");
        assert_eq!(
            place(&rule, &def, u(18_446_744_073_709_551_614)),
            "nowhere 18446744073709551614"
        );
        let (def, rule) = wide_rule(
            "PARTITION BY RANGE (`u` DIV 1) (PARTITION p0 VALUES LESS THAN (100), \
             PARTITION p1 VALUES LESS THAN (10000000000000000000), \
             PARTITION p2 VALUES LESS THAN MAXVALUE)",
        );
        assert_eq!(place(&rule, &def, u(9_223_372_036_854_775_808)), "p1");
        assert_eq!(place(&rule, &def, u(18_446_744_073_709_551_615)), "p2");
        // HASH (u): the servers hash the wrapped signed value (MariaDB:
        // 18446744073709551614 in p2 of 7, 10^19 in p6).
        let (def, rule) = wide_rule("PARTITION BY HASH (`u`) PARTITIONS 7");
        for (v, want) in [
            (5, "p5"),
            (9_223_372_036_854_775_807, "p0"),
            (9_223_372_036_854_775_808, "p1"),
            (10_000_000_000_000_000_000, "p6"),
            (18_446_744_073_709_551_614, "p2"),
            (18_446_744_073_709_551_615, "p1"),
        ] {
            assert_eq!(place(&rule, &def, u(v)), want, "{v}");
        }
        // A signed function wraps a bound above i64::MAX: nothing is
        // below -2^63, and 2^63 lists -2^63.
        let (def, rule) = wide_rule(
            "PARTITION BY RANGE (`s`) (PARTITION p0 VALUES LESS THAN (9223372036854775808))",
        );
        assert_eq!(place(&rule, &def, s(5)), "nowhere 5");
        let (def, rule) = wide_rule(
            "PARTITION BY LIST (`s`) (PARTITION p0 VALUES IN (9223372036854775808), \
             PARTITION p1 VALUES IN (1))",
        );
        assert_eq!(place(&rule, &def, s(i64::MIN)), "p0");
        assert_eq!(place(&rule, &def, s(2)), "nowhere 2");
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
