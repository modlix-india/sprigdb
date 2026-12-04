//! Hybrid search: a block of one stored table ordered by
//! `SPRIG_HYBRID(MATCH (cols) AGAINST (text), VEC_DISTANCE_*(col, q)
//! [, options]) DESC` with a `LIMIT`.
//!
//! ```text
//! hybrid(block):
//!   C := max(options.candidates (100), LIMIT + OFFSET), at most 10,000
//!   text list:   the full-text index's rows, best first, read at the
//!                statement's view; the table's own conditions checked on
//!                each; the first C with a score above 0 by (score desc,
//!                primary key); every row read when the index can't list
//!   vector list: the vector index's nearest rows (asked for C, then what
//!                the pass rate needs, up to 10,000), read at the
//!                statement's view, conditions checked, exact distance from
//!                the stored bytes; the first C by (distance, primary key);
//!                every row read when there is no index, the index answers
//!                short or fails, the transaction has writes of its own,
//!                `exact` is set, under 1% pass or 10,000 aren't enough
//!   fuse:        each row of either list scored (rrf or score fusion)
//!   rewrite:     the first LIMIT + OFFSET fused rows by (score desc, key)
//!                become the table's only access path (point reads, the
//!                conditions checked again); the call becomes
//!                SPRIG_HYBRID_SCORE(<scores>, key), a lookup of the row's
//!                key by its storage key bytes (a miss is 1105); ties go
//!                by the key
//! LIMIT 0, or a WHERE that is always false: no list, no row
//! no full-text search to ask (planning without reading): the text list
//!                from every row, scored by MATCH
//! refused (1235): another shape, no LIMIT (SQL_CALC_FOUND_ROWS too), other
//!                ORDER BY keys, a locking read (or storage that doesn't
//!                say it never locks), a WHERE with effects of its own
//! ```
//!
//! Both lists see exactly the rows the statement sees, so a row a
//! condition (row-level security's predicate included) removes takes no
//! place in either list. The statement's own conditions are kept, so they
//! are checked again as the rows are read.

use std::cmp::Ordering;
use std::sync::Arc;

use sprig_engine::row::{ColumnType, Value};
use sprig_exec::hybrid::{self as hy, HybridOptions, Place};
use sprig_exec::{Compiled, Ctx, Expr, ExprType, Result, SqlError, VecMetric, VecSpec, compile};

use super::{Cx, Path, ROW};
use crate::access::{Counters, Fetch, KeyRange};
use crate::catalog::{KeyId, TableDef};
use crate::exprs;
use crate::resolve::{Block, RelKind};

/// `ef` for a list of `want` rows (as the vector path asks).
fn ef_for(want: usize) -> usize {
    128.max(want * 2)
}

/// Whether `e` calls `SPRIG_HYBRID` anywhere.
fn calls(e: &Expr) -> bool {
    if matches!(e, Expr::Func(n, _) if n == hy::FUNCTION) {
        return true;
    }
    let mut any = false;
    exprs::for_children(e, &mut |x| any |= calls(x));
    any
}

/// The next list size after `n` rows gave `kept` of the `c` wanted from
/// `read` rows: at least ×4, else what the pass rate so far says (+25%).
#[allow(clippy::cast_precision_loss)] // list sizes are at most a table's rows
fn grow(n: usize, c: usize, kept: usize, read: usize) -> usize {
    let rate = kept.max(1) as f64 / read.max(1) as f64;
    // Finite and positive: at most c / (1 / read) rows.
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let by_rate = (c as f64 / rate * 1.25).ceil() as usize;
    n.saturating_mul(4).max(by_rate)
}

/// The keys a list has read already (by their storage key bytes), so a
/// larger round reads only the new ones.
#[derive(Default)]
struct Seen {
    keys: std::collections::HashSet<Vec<u8>>,
    count: usize,
}

impl Seen {
    fn fresh(&mut self, types: &[ColumnType], keys: &[Vec<Value>]) -> Result<Vec<Vec<Value>>> {
        let mut out = Vec::new();
        for k in keys {
            if self.keys.insert(hy::key_bytes(types, k)?) {
                out.push(k.clone());
            }
        }
        self.count += out.len();
        Ok(out)
    }
}

/// One row of a list: its primary key and its value (score or distance).
struct Entry {
    key: Vec<Value>,
    value: f64,
}

/// What one search needs, compiled.
struct Lists<'b> {
    table: &'b Arc<TableDef>,
    base: usize,
    pk: Vec<usize>,
    checks: Vec<Compiled>,
    counters: Arc<Counters>,
}

impl Lists<'_> {
    fn key_cmp(&self, a: &[Value], b: &[Value]) -> Ordering {
        for ((x, y), col) in a.iter().zip(b).zip(&self.pk) {
            match self.table.columns[*col].ty.compare(x, y) {
                Ordering::Equal => {}
                o => return o,
            }
        }
        Ordering::Equal
    }

    /// The row as the block's slots see it, or `None` when the conditions
    /// refuse it.
    fn admit(&self, ctx: &mut Ctx<'_>, row: Vec<Value>) -> Option<Vec<Value>> {
        let mut full = vec![Value::Null; self.base];
        full.extend(row);
        self.checks
            .iter()
            .all(|c| matches!(c.eval_bool(ctx, &full), Ok(true)))
            .then_some(full)
    }

    fn key_of(&self, full: &[Value]) -> Vec<Value> {
        self.pk
            .iter()
            .map(|c| full[self.base + c].clone())
            .collect()
    }

    /// Every row the conditions keep, with `value`'s answer for it.
    fn every_row(
        &self,
        cx: &Cx<'_>,
        value: &Compiled,
        keep: &dyn Fn(f64) -> bool,
    ) -> Result<Vec<Entry>> {
        let mut ctx = Ctx::new(&cx.session);
        let mut cur = cx.storage.scan(
            self.table,
            KeyId::Primary,
            vec![KeyRange::all()],
            false,
            Fetch::Row,
            Arc::clone(&self.counters),
        )?;
        let mut out = Vec::new();
        while let Some(row) = cur.next()? {
            let Some(full) = self.admit(&mut ctx, row) else {
                continue;
            };
            if let Some(v) = number(value.eval(&mut ctx, &full)?)
                && keep(v)
            {
                out.push(Entry {
                    key: self.key_of(&full),
                    value: v,
                });
            }
        }
        Ok(out)
    }

    /// The rows `keys` names that exist at the statement's view and pass,
    /// with `value`'s answer, in `keys`' order.
    fn read(&self, cx: &Cx<'_>, keys: &[Vec<Value>], value: &Compiled) -> Result<Vec<Entry>> {
        let mut ctx = Ctx::new(&cx.session);
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            let Some(row) = cx.storage.get(self.table, k, &self.counters)? else {
                continue;
            };
            let Some(full) = self.admit(&mut ctx, row) else {
                continue;
            };
            if let Some(v) = number(value.eval(&mut ctx, &full)?) {
                out.push(Entry {
                    key: self.key_of(&full),
                    value: v,
                });
            }
        }
        Ok(out)
    }

    /// The first `c` of `list` by `value` (descending when `desc`), then
    /// key.
    fn first(&self, mut list: Vec<Entry>, c: usize, desc: bool) -> Vec<Entry> {
        list.sort_by(|a, b| {
            let o = a.value.total_cmp(&b.value);
            (if desc { o.reverse() } else { o }).then_with(|| self.key_cmp(&a.key, &b.key))
        });
        list.truncate(c);
        list
    }
}

fn number(v: Value) -> Option<f64> {
    match v {
        Value::Double(d) if d.is_finite() => Some(d),
        Value::Float(f) if f.is_finite() => Some(f64::from(f)),
        _ => None,
    }
}

impl Cx<'_> {
    /// Serves `ORDER BY SPRIG_HYBRID(...) DESC LIMIT n` (see the module):
    /// rewrites `block` and adds the condition that keeps the fused rows to
    /// `filters`. A block that doesn't call `SPRIG_HYBRID` is left alone;
    /// one that calls it in any other shape is refused.
    #[allow(clippy::too_many_lines)] // the shape checks, then the two lists
    pub(super) fn hybrid(
        &self,
        block: &mut Block,
        filters: &[Expr],
        late: &[Expr],
        impossible: bool,
    ) -> Result<Option<Rows>> {
        let anywhere = filters
            .iter()
            .chain(late)
            .chain(block.items.iter().map(|i| &i.expr))
            .chain(block.order_by.iter().map(|(e, _)| e))
            .chain(block.group_by.iter())
            .chain(block.having.iter())
            .chain(block.aggs.iter().filter_map(|a| a.arg.as_ref()))
            .any(calls);
        if !anywhere {
            return Ok(None);
        }
        let refuse = || Err(hy::unserved());
        let Some((call, true)) = block.order_by.first().cloned() else {
            return refuse();
        };
        let Expr::Func(name, args) = &call else {
            return refuse();
        };
        if name.as_str() != hy::FUNCTION {
            return refuse();
        }
        // Another sort key would order ties otherwise than the lists cut
        // them (by key), so rows at the LIMIT edge could be wrong.
        if block.order_by.len() != 1 {
            return Err(SqlError::unsupported(
                "SPRIG_HYBRID with other ORDER BY keys",
            ));
        }
        if block.rels.len() != 1
            || block.grouped
            || block.distinct
            || block.having.is_some()
            || !block.semis.is_empty()
            || !block.applies.is_empty()
            || !block.windows.is_empty()
            || !late.is_empty()
            || filters.iter().any(calls)
            || filters.iter().any(super::side_effects)
            || block.group_by.iter().any(calls)
        {
            return refuse();
        }
        // Every other call is this one, in the select list or the order.
        let mut stray = false;
        for e in block
            .items
            .iter()
            .map(|i| &i.expr)
            .chain(block.order_by.iter().skip(1).map(|(e, _)| e))
        {
            let _ = exprs::rewrite(e, &mut |x| {
                if *x == call {
                    return Some(Expr::Null);
                }
                if matches!(x, Expr::Func(n, _) if n == hy::FUNCTION) {
                    stray = true;
                }
                None
            });
        }
        if stray {
            return refuse();
        }
        let rel = &block.rels[0];
        let RelKind::Table(table) = &rel.kind else {
            return refuse();
        };
        let table = Arc::clone(table);
        let base = rel.base;
        let width = table.columns.len();
        let Some(primary) = table.primary.as_ref() else {
            return refuse();
        };
        let pk: Vec<usize> = primary.parts.iter().map(|p| p.column).collect();
        // A locking read would lock every candidate both lists read, not
        // just the rows returned.
        if self.storage.locks_rows(&table) {
            return Err(SqlError::unsupported("SPRIG_HYBRID with a locking read"));
        }
        // Without a LIMIT (`SQL_CALC_FOUND_ROWS` plans the statement
        // without it, too) every row would need a place: refused.
        let Some(need) = block
            .limit
            .and_then(|l| usize::try_from(l.saturating_add(block.offset)).ok())
        else {
            return refuse();
        };
        if need > hy::MAX_CANDIDATES {
            return Err(hy::limit_invalid("LIMIT with OFFSET"));
        }

        // The arguments: MATCH on this table, a distance of one of its
        // columns to a constant, constant options.
        let (m, d, opts) = match args.as_slice() {
            [m, d] => (m, d, None),
            [m, d, o] => (m, d, Some(o)),
            _ => return refuse(),
        };
        let Expr::Func(mname, margs) = m else {
            return refuse();
        };
        if mname.as_str() != sprig_exec::FtSpec::FUNCTION {
            return refuse();
        }
        let Some(spec) = sprig_exec::FtSpec::of_call(margs) else {
            return refuse();
        };
        if spec.schema != table.schema || spec.table != table.name {
            return refuse();
        }
        let Expr::Func(dname, dargs) = d else {
            return refuse();
        };
        let Some(metric) = VecMetric::of_function(dname) else {
            return refuse();
        };
        let [a, b] = dargs.as_slice() else {
            return refuse();
        };
        let ((Expr::Column(col), q) | (q, Expr::Column(col))) = (a, b) else {
            return refuse();
        };
        let Some(vcol) = col.slot.checked_sub(base).filter(|x| *x < width) else {
            return refuse();
        };
        if !exprs::is_const(q) || margs.get(1).is_none_or(|t| !exprs::is_const(t)) {
            return refuse();
        }
        let options = match opts {
            None => HybridOptions::default(),
            Some(o) => {
                if !exprs::is_const(o) {
                    return refuse();
                }
                let v = self.eval_const(o).map(|(v, _)| v);
                match v {
                    Some(Value::Str(b) | Value::Bytes(b)) => {
                        HybridOptions::parse(Some(b.as_ref()))?
                    }
                    Some(Value::Null) => HybridOptions::default(),
                    _ => HybridOptions::parse(Some(b"?"))?,
                }
            }
        };
        let c = options.candidates.max(need);
        let cols: Vec<Expr> = pk
            .iter()
            .map(|c| {
                let def = &table.columns[*c];
                Expr::Column(sprig_exec::ColumnRef {
                    slot: base + c,
                    ty: def.ty,
                    nullable: def.nullable,
                    name: def.name.clone(),
                    mb3: def.mb3,
                    zerofill: def.zerofill,
                })
            })
            .collect();
        // A condition that is always false (a policy that hides every row,
        // say), or `LIMIT 0`: no list is made, no row is read.
        if impossible || block.limit == Some(0) {
            return finish(block, &call, &cols, Vec::new()).map(Some);
        }

        // The table's own conditions, checked on every row of both lists.
        let mut checks = Vec::with_capacity(filters.len());
        for e in filters {
            if exprs::slots(e)
                .iter()
                .any(|s| *s < base || *s >= base + width)
            {
                return refuse();
            }
            checks.push(compile(e, &self.session)?);
        }
        let types: Vec<ColumnType> = pk.iter().map(|c| table.columns[*c].ty).collect();
        let lists = Lists {
            table: &table,
            base,
            pk: pk.clone(),
            checks,
            counters: Counters::new(),
        };

        // The text list.
        let text_value = compile(m, &self.session)?;
        let query = match self.eval_const(&margs[1]) {
            Some((v, _)) if v.is_null() => None,
            Some((v, ty)) => sprig_exec::value_text(&v, &ty, self.session.persona),
            None => None,
        };
        let text = match (&query, self.session.info.fulltext.as_ref()) {
            (None, _) => Vec::new(),
            // No search to ask (planning without reading, as a PREPARE's
            // description does): the rows themselves, scored by MATCH as
            // the statement would score them (none, when storage holds no
            // rows).
            (Some(_), None) => {
                let all = lists.every_row(self, &text_value, &|v| v > 0.0)?;
                lists.first(all, c, true)
            }
            (Some(q), Some(ft)) => {
                // The search's first n rows (n from c, x4): enough once c of
                // them pass and the last one scores below the c-th kept
                // (rows after it can't tie in), or the search has no more
                // (a host gives fewer than n, or every row, then).
                let mut n = c.max(64);
                let mut seen = Seen::default();
                let mut kept: Vec<Entry> = Vec::new();
                loop {
                    let Some((_, keys)) = ft.top_hits(&spec, q, n)? else {
                        let all = lists.every_row(self, &text_value, &|v| v > 0.0)?;
                        break lists.first(all, c, true);
                    };
                    // Only rows not read in an earlier round.
                    let fresh = seen.fresh(&types, &keys)?;
                    kept.extend(
                        lists
                            .read(self, &fresh, &text_value)?
                            .into_iter()
                            .filter(|e| e.value > 0.0),
                    );
                    let mut done = keys.len() != n;
                    if !done && kept.len() >= c {
                        let mut by: Vec<f64> = kept.iter().map(|e| e.value).collect();
                        by.sort_by(|a, b| b.total_cmp(a));
                        let last = keys.last().map_or(Ok(0.0), |k| ft.score(&spec, q, k))?;
                        done = last < by[c - 1];
                    }
                    if done {
                        break lists.first(kept, c, true);
                    }
                    n = grow(n, c, kept.len(), seen.count);
                }
            }
        };

        // The vector list.
        let dist_value = compile(d, &self.session)?;
        let qv = match self.eval_const(q) {
            Some((Value::Bytes(b) | Value::Str(b), _)) => sprig_exec::vector::floats(&b),
            _ => None,
        };
        let mut vector: Option<Vec<Entry>> = None;
        // A zero or broken query vector has no nearest rows to ask for.
        let usable = qv.as_ref().is_some_and(|v| {
            !v.is_empty() && v.iter().all(|x| x.is_finite()) && v.iter().any(|x| *x != 0.0)
        });
        if usable
            && !options.exact
            && !self.storage.pending_writes()
            && let (Some(vs), Some(qv)) = (self.session.info.vectors.as_ref(), qv.as_ref())
        {
            let vspec = VecSpec {
                schema: table.schema.clone(),
                table: table.name.clone(),
                column: table.columns[vcol].name.clone(),
                metric,
            };
            let mut want = c;
            let mut seen = Seen::default();
            let mut got: Vec<Entry> = Vec::new();
            loop {
                // Any trouble with the index (none, building, failed, not
                // caught up): the list from every row, never a failed
                // statement.
                let Ok(Some(hits)) = vs.nearest(&vspec, qv, want, ef_for(want)) else {
                    break;
                };
                let fresh = seen.fresh(&types, &hits.keys)?;
                got.extend(lists.read(self, &fresh, &dist_value)?);
                if got.len() >= c {
                    vector = Some(lists.first(std::mem::take(&mut got), c, false));
                    break;
                }
                // A graph that has no more to give, under 1% of the nearest
                // rows passing (`vector.exact_below_sel`), or 10,000 not
                // being enough: every row is read. A short graph (a failing
                // or shedding index, rows deleted since the view) is never
                // taken for the whole list.
                if !hits.more || want >= hy::MAX_CANDIDATES || got.len() * 100 < seen.count {
                    break;
                }
                want = grow(want, c, got.len(), seen.count).min(hy::MAX_CANDIDATES);
            }
        }
        let vector = match vector {
            Some(v) => v,
            None => {
                let all = lists.every_row(self, &dist_value, &|_| true)?;
                lists.first(all, c, false)
            }
        };

        // Fusion, over the rows of either list (merged by key).
        let mut places: Vec<(Vec<Value>, Place)> = Vec::with_capacity(text.len() + vector.len());
        for (i, e) in text.into_iter().enumerate() {
            places.push((
                e.key,
                Place {
                    text: Some((i + 1, e.value)),
                    vector: None,
                },
            ));
        }
        for (i, e) in vector.into_iter().enumerate() {
            places.push((
                e.key,
                Place {
                    text: None,
                    vector: Some((i + 1, e.value)),
                },
            ));
        }
        places.sort_by(|a, b| lists.key_cmp(&a.0, &b.0));
        let mut merged: Vec<(Vec<Value>, Place)> = Vec::with_capacity(places.len());
        for (k, p) in places {
            match merged.last_mut() {
                Some((lk, lp)) if lists.key_cmp(lk, &k) == Ordering::Equal => {
                    lp.text = lp.text.or(p.text);
                    lp.vector = lp.vector.or(p.vector);
                }
                _ => merged.push((k, p)),
            }
        }
        let mut scored: Vec<(Vec<Value>, f64)> = merged
            .into_iter()
            .map(|(k, p)| {
                let s = hy::fuse(&p, metric, &options);
                (k, s)
            })
            .collect();
        // Only the first LIMIT + OFFSET can come back, in this order (the
        // statement's own sort: score descending, then the key); its
        // conditions hold for them at the same view.
        scored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| lists.key_cmp(&a.0, &b.0)));
        scored.truncate(need);

        finish(block, &call, &cols, scored).map(Some)
    }
}

/// The rows a served block reads: the fused rows to return, best first.
pub(super) struct Rows {
    keys: Vec<Vec<Value>>,
}

impl Rows {
    /// The table's only access path: point reads of the rows, in their
    /// order; the block's `local` conditions are checked again on them.
    pub(super) fn path(&self, local: usize) -> Path {
        let rows = self.keys.len() as f64;
        Path {
            key: KeyId::Primary,
            ranges: self.keys.iter().cloned().map(KeyRange::point).collect(),
            full: false,
            set: None,
            rows,
            cost: rows * ROW,
            covering: false,
            kept: (0..local).collect(),
            ft: None,
            vec: None,
        }
    }
}

/// Puts the fused scores into the block: the call becomes
/// `SPRIG_HYBRID_SCORE(<scores>, pk...)`, a lookup of the row's key (by its
/// storage key bytes), ties go by the key, and the rows are those of
/// `scored` only.
fn finish(
    block: &mut Block,
    call: &Expr,
    cols: &[Expr],
    scored: Vec<(Vec<Value>, f64)>,
) -> Result<Rows> {
    let types: Vec<ColumnType> = cols
        .iter()
        .filter_map(|c| match c {
            Expr::Column(c) => Some(c.ty),
            _ => None,
        })
        .collect();
    let blob = Expr::Typed(Box::new((
        Value::Bytes(hy::encode_scores(&types, &scored)?.into()),
        ExprType::string(
            0,
            sprig_engine::keys::collation::Collation::Binary,
            sprig_exec::types::Derivation::Implicit,
        ),
    )));
    let mut args = Vec::with_capacity(cols.len() + 1);
    args.push(blob);
    args.extend(cols.iter().cloned());
    let scores = Expr::Func(hy::SCORE_FUNCTION.to_owned(), args);
    let swap = |e: &Expr| exprs::rewrite(e, &mut |x| (x == call).then(|| scores.clone()));
    for item in &mut block.items {
        item.expr = swap(&item.expr);
    }
    for (e, _) in &mut block.order_by {
        *e = swap(e);
    }
    for c in cols {
        block.order_by.push((c.clone(), false));
    }
    Ok(Rows {
        keys: scored.into_iter().map(|(k, _)| k).collect(),
    })
}
