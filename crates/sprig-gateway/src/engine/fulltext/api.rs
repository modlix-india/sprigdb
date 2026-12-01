//! Search indexes on engine tables answer the search service: the Search
//! API (`Search.Query`) and `sprig_search()` read the table's apply-time
//! full-text index of the search index (the one SQL `MATCH` uses), not a
//! MariaDB-era copy (SE1060, SE1061).
//!
//! ```text
//! query(tenant, table, index, ast, ops):
//!   the index (built and synced with the unit's commits, as for MATCH)
//!   compile the ast (sprig_search::eval): candidates from the postings,
//!     the clauses the index can't decide checked on each row
//!   scores: InnoDB's relevance of the query's positive words (Matched:
//!     statistics of the matching rows only)
//!   order: score, then the search key; each op as a copy answers it
//! ```
//!
//! Rows are read by key in one snapshot, only those a check or a facet
//! needs, best first for `Top k`. Hits carry the key a copy would make
//! ([`sprig_search::schema::Key`] of the primary key's values as text), so
//! the front ends re-read rows through the caller's session as before.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use sprig_catalog::TenantCatalog;
use sprig_common::ids::ObjectId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::row::record;
use sprig_engine::txn::TxnOptions;
use sprig_search::def::{FieldDef, FieldKind, IndexDef, Model, Source};
use sprig_search::eval::{self, Compiled, DocValues, Within};
use sprig_search::innodb::{self, DocId, Postings};
use sprig_search::query::SearchQuery;
use sprig_search::rpc::{Answer, Op};
use sprig_search::schema::{Key, KeyPart, Val};
use sprig_search::{Hit, Scoring};

use super::{FtIndex, Manager, lock, manager};
use crate::engine::row::Datum;
use crate::engine::store::Tx;
use crate::engine::table::TableDef;

/// Where a search index is served.
pub(crate) enum Route {
    /// On an engine table: its apply-time full-text index.
    Table(Arc<TableDef>),
    /// On the engine but not served there (the reason).
    Refused(String),
    /// A tenant without engine databases: the MariaDB-era copies.
    Copies,
}

/// Where `idx` of `cat`'s tenant is served.
pub(crate) fn route(cat: &TenantCatalog, idx: &IndexDef) -> Route {
    let Some(ec) = crate::engine::catalog::of(cat) else {
        return Route::Copies;
    };
    if idx.model != Model::Table {
        return Route::Refused(format!(
            "search index '{}' is on a {}; search indexes on {}s aren't served on the storage engine yet",
            idx.name,
            if idx.model == Model::Kv {
                "key-value namespace"
            } else {
                "collection"
            },
            if idx.model == Model::Kv {
                "namespace"
            } else {
                "collection"
            },
        ));
    }
    match ec.tables.get(&ObjectId(idx.object_id)) {
        Some(p) => match p.as_ref() {
            Ok(t) => Route::Table(Arc::clone(t)),
            Err(e) => Route::Refused(format!(
                "search index '{}': its table isn't served by the storage engine: {e}",
                idx.name
            )),
        },
        None => Route::Refused(format!(
            "search index '{}': its table '{}' isn't a table of the storage engine",
            idx.name, idx.object
        )),
    }
}

/// The refusal of a search index the engine doesn't serve.
pub(crate) fn refused(msg: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::SearchUnsupported, msg)
}

/// The index of `table` serving search index `idx` (built when missing).
async fn index_of(
    tenant: u64,
    table: &TableDef,
    idx: &IndexDef,
) -> Result<(Arc<FtIndex>, &'static Arc<Manager>)> {
    let m = manager().ok_or_else(|| {
        let mut e = SprigError::new(
            SprigCode::SearchUnavailable,
            "the node's full-text indexes didn't start",
        );
        e.retryable = true;
        e
    })?;
    if !table.search.iter().any(|k| k.name == idx.name) {
        // `CREATE SEARCH INDEX` succeeded, but the engine can't follow it.
        return Err(SprigError::new(
            SprigCode::SearchNoIndexForMatch,
            format!(
                "search index '{}' isn't served on the storage engine: each of its TEXT fields must be a \
                 stored character column, all of one character set",
                idx.name
            ),
        ));
    }
    let eng = crate::engine::engine()?;
    let sp = eng.space(tenant, table).await?;
    let ixs = m.sync_table(tenant, table, &sp)?;
    let ix = ixs
        .into_iter()
        .find(|x| x.def.search && x.def.key == idx.name)
        .ok_or_else(|| SprigError::internal("search index: its full-text index wasn't made"))?;
    Ok((ix, m))
}

/// Builds the index of `idx` and waits up to `wait` for it (`CREATE` and
/// `ALTER SEARCH INDEX`); a build still running after that is logged.
///
/// # Errors
/// The index couldn't be made.
pub(crate) async fn prepare(
    tenant: u64,
    table: &TableDef,
    idx: &IndexDef,
    wait: std::time::Duration,
) -> Result<()> {
    let (ix, _) = index_of(tenant, table, idx).await?;
    if ix.handle.phase() == super::Phase::Building {
        let h = Arc::clone(&ix.handle);
        let r = tokio::task::spawn_blocking(move || h.wait_built(wait))
            .await
            .map_err(|e| SprigError::internal(e.to_string()))?;
        if let Err(e) = r {
            tracing::info!(index = idx.name, error = %e, "search index still building");
        }
    }
    Ok(())
}

/// Whether `idx`'s index is ready on this node, and its state as `SHOW
/// SEARCH INDEXES` prints it.
pub(crate) async fn state(tenant: u64, table: &TableDef, idx: &IndexDef) -> (bool, String) {
    match index_of(tenant, table, idx).await {
        Ok((ix, _)) => match ix.handle.phase() {
            super::Phase::Ready => (true, "ready on this node".to_owned()),
            super::Phase::Building => (false, "building on this node".to_owned()),
            super::Phase::Failed(e) => (false, format!("failed on this node: {e}")),
            super::Phase::Stopped => (false, "stopped".to_owned()),
        },
        Err(e) => (false, e.message),
    }
}

/// Runs `ops` over `query` on the index of `idx`, after the unit's commits
/// up to now: the answers, and the position covered (JSON).
///
/// # Errors
/// 39821 for an index the engine left out; 39827 past an op's `max`;
/// 39828/39823 for what the query asks that the index can't serve.
pub(crate) async fn query(
    tenant: u64,
    table: Arc<TableDef>,
    idx: Arc<IndexDef>,
    query: SearchQuery,
    ops: Vec<Op>,
) -> Result<(Vec<Answer>, String)> {
    let (ix, m) = index_of(tenant, &table, &idx).await?;
    tokio::task::spawn_blocking(move || {
        ix.ready(m.dispatcher())?;
        let applied = ix.handle.committed();
        let answers = Run::new(&ix, &table, &idx, &query)?.ops(&ops)?;
        let pos = serde_json::json!({ format!("unit {}", ix.def.unit().0): applied.to_string() });
        Ok((answers, pos.to_string()))
    })
    .await
    .map_err(|e| SprigError::internal(e.to_string()))?
}

/// A row as the checks and facets read it.
struct Row<'a> {
    vals: Vec<Datum>,
    table: &'a TableDef,
    key: Key,
}

fn val_of(d: &Datum, col: &crate::engine::table::Column) -> Val {
    match d {
        Datum::Null => Val::Null,
        Datum::Int(v) => Val::Int(*v),
        Datum::UInt(v) | Datum::Bit(v) | Datum::Set(v) => Val::UInt(*v),
        Datum::Year(v) => Val::Int(i64::from(*v)),
        Datum::Float(v) => Val::Float(f64::from(*v)),
        Datum::Double(v) => Val::Float(*v),
        Datum::Decimal(v) => v.to_string().parse().map_or(Val::Null, Val::Float),
        Datum::Str(b) => Val::Str(String::from_utf8_lossy(b).into_owned()),
        Datum::Bytes(b) => Val::Bytes(b.to_vec()),
        Datum::Json(b) => serde_json::from_slice(b).map_or_else(
            |_| Val::Str(String::from_utf8_lossy(b).into_owned()),
            Val::Json,
        ),
        Datum::Enum(i) => usize::from(*i)
            .checked_sub(1)
            .and_then(|i| col.members.get(i))
            .map_or(Val::Str(String::new()), |m| {
                Val::Str(String::from_utf8_lossy(m).into_owned())
            }),
        Datum::Timestamp(t) => Val::Int(i64::from(t.seconds) * 1000 + i64::from(t.micros / 1000)),
        other => {
            Val::Str(String::from_utf8_lossy(&crate::engine::assign::text_of(other)).into_owned())
        }
    }
}

impl DocValues for Row<'_> {
    fn values(&self, f: &FieldDef) -> Vec<Val> {
        if f.source != Source::Column {
            return Vec::new();
        }
        let Some(p) = self.table.column(&f.source_ref) else {
            return Vec::new();
        };
        match self.vals.get(p) {
            None | Some(Datum::Null) => Vec::new(),
            Some(d) => vec![val_of(d, &self.table.columns[p])],
        }
    }

    fn key(&self) -> Option<&Key> {
        Some(&self.key)
    }
}

/// One search over one index snapshot.
struct Run<'a> {
    ix: &'a FtIndex,
    table: &'a TableDef,
    idx: &'a IndexDef,
    c: Compiled,
    snap: sprig_search::ftindex::FtSnapshot,
    /// Search keys and row keys of the documents seen, by document.
    seen: HashMap<DocId, (Key, Vec<u8>)>,
    tx: Option<Tx>,
}

impl<'a> Run<'a> {
    fn new(
        ix: &'a FtIndex,
        table: &'a TableDef,
        idx: &'a IndexDef,
        q: &SearchQuery,
    ) -> Result<Self> {
        let key = table
            .search
            .iter()
            .find(|k| k.name == idx.name)
            .ok_or_else(|| SprigError::internal("search index: no key"))?;
        let cols: HashSet<usize> = key.cols.iter().copied().collect();
        let in_index = |f: &FieldDef| {
            f.source == Source::Column
                && f.kind == FieldKind::Text
                && table
                    .column(&f.source_ref)
                    .is_some_and(|p| cols.contains(&p))
        };
        let c = eval::compile(q, idx, &ix.kind.an, &in_index)?;
        Ok(Self {
            snap: ix.kind.store.snapshot(),
            ix,
            table,
            idx,
            c,
            seen: HashMap::new(),
            tx: None,
        })
    }

    /// The search keys (and row keys) of `docs`; documents that aren't
    /// rows any more are left out.
    fn keys_of(&mut self, docs: &[DocId]) -> Result<()> {
        let want: Vec<DocId> = docs
            .iter()
            .copied()
            .filter(|d| !self.seen.contains_key(d))
            .collect();
        if want.is_empty() {
            return Ok(());
        }
        let pk_schema = lock(&self.ix.kind.ex).pk_schema.clone();
        for (d, h) in want.iter().zip(self.snap.hits_of(&want)) {
            let Some(h) = h else {
                continue;
            };
            let vals = record::decode(&pk_schema, &Bytes::from(h.pk))?;
            let parts: Vec<KeyPart> = vals
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    let ty = self.idx.key_types.get(i).map_or("", String::as_str);
                    crate::search::runtime::key_part_from_text(
                        &crate::engine::assign::text_of(v),
                        ty,
                    )
                })
                .collect();
            self.seen.insert(*d, (Key::of_parts(&parts), h.key));
        }
        Ok(())
    }

    /// The row of document `d` (`None`: gone since the snapshot).
    fn row(&mut self, d: DocId) -> Result<Option<Row<'a>>> {
        let Some((key, rk)) = self.seen.get(&d).cloned() else {
            return Ok(None);
        };
        if self.tx.is_none() {
            self.tx = Some(Tx::begin(&self.ix.kind.eng, TxnOptions::default())?);
        }
        let mut full = self.ix.def.prefix();
        full.extend_from_slice(&rk);
        let Some(raw) = self
            .tx
            .as_mut()
            .map(|t| t.get(&full))
            .transpose()?
            .flatten()
        else {
            return Ok(None);
        };
        let vals = self.ix.kind.decode(&raw)?;
        Ok(Some(Row {
            vals,
            table: self.table,
            key,
        }))
    }

    /// Every document that can match, keys known, `Keys` applied.
    fn candidates(&mut self) -> Result<Vec<DocId>> {
        let docs = match self.c.candidates(&self.snap) {
            Some(d) => d,
            None => self.snap.live_docs(),
        };
        self.keys_of(&docs)?;
        let keys = self.c.keys().cloned();
        Ok(docs
            .into_iter()
            .filter(|d| {
                self.seen
                    .get(d)
                    .is_some_and(|(k, _)| keys.as_ref().is_none_or(|ks| ks.contains(k)))
            })
            .collect())
    }

    /// Whether document `d` matches (its row read when the index can't
    /// tell alone).
    fn matches(&mut self, d: DocId) -> Result<bool> {
        if self.c.exact() {
            return Ok(true);
        }
        let an = Arc::clone(&self.ix.kind);
        Ok(match self.row(d)? {
            Some(r) => self.c.check(&r, &an.an),
            None => false,
        })
    }

    /// Scores of `docs`: InnoDB's relevance of the query's positive words,
    /// over the whole index or (`within`) over those documents alone; 1
    /// for a query without words.
    fn scores(&self, docs: &[DocId], within: bool) -> HashMap<DocId, f32> {
        let Some(node) = self.c.rank_node() else {
            return docs.iter().map(|&d| (d, 1.0)).collect();
        };
        let ranked = if within {
            let allow: HashSet<DocId> = docs.iter().copied().collect();
            innodb::rank(
                &node,
                &Within {
                    inner: &self.snap,
                    allow: &allow,
                },
            )
        } else {
            innodb::rank(&node, &self.snap as &dyn Postings)
        };
        let mut out: HashMap<DocId, f32> = docs.iter().map(|&d| (d, 0.0)).collect();
        for (d, s) in ranked {
            if let Some(x) = out.get_mut(&d) {
                *x = s;
            }
        }
        out
    }

    /// `docs` as hits, best first (score, then search key).
    fn order(&self, docs: &[DocId], scores: &HashMap<DocId, f32>) -> Vec<Hit> {
        let mut hits: Vec<Hit> = docs
            .iter()
            .filter_map(|d| {
                let (k, _) = self.seen.get(d)?;
                Some(Hit {
                    score: scores.get(d).copied().unwrap_or(0.0),
                    part: 0,
                    key: k.clone(),
                })
            })
            .collect();
        hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
        hits
    }

    /// Every match (39827 past `max`), with their documents.
    fn every(&mut self, max: usize) -> Result<Vec<DocId>> {
        let cands = self.candidates()?;
        let mut out = Vec::new();
        for d in cands {
            if self.matches(d)? {
                out.push(d);
                if out.len() > max {
                    return Err(window_exceeded(max));
                }
            }
        }
        Ok(out)
    }

    /// The best `k` matches.
    fn top(&mut self, k: usize, scoring: Scoring) -> Result<Vec<Hit>> {
        if scoring == Scoring::Matched {
            // Statistics of the matches alone: every match first.
            let all = self.every(usize::MAX)?;
            let scores = self.scores(&all, true);
            let mut hits = self.order(&all, &scores);
            hits.truncate(k);
            return Ok(hits);
        }
        let cands = self.candidates()?;
        let scores = self.scores(&cands, false);
        let ordered = self.order(&cands, &scores);
        if self.c.exact() {
            let mut hits = ordered;
            hits.truncate(k);
            return Ok(hits);
        }
        // Checked best first, until k match.
        let by_key: HashMap<Key, DocId> = cands
            .iter()
            .filter_map(|d| self.seen.get(d).map(|(k, _)| (k.clone(), *d)))
            .collect();
        let mut out = Vec::with_capacity(k.min(ordered.len()));
        for h in ordered {
            if out.len() >= k {
                break;
            }
            let Some(&d) = by_key.get(&h.key) else {
                continue;
            };
            if self.matches(d)? {
                out.push(h);
            }
        }
        Ok(out)
    }

    fn facet(
        &mut self,
        path: &str,
        n: usize,
        bounds: Option<&[f64]>,
    ) -> Result<Vec<sprig_search::search::Bucket>> {
        let f = self
            .idx
            .fields
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(path) && f.fast())
            .cloned()
            .ok_or_else(|| {
                SprigError::new(
                    SprigCode::SearchFieldType,
                    format!("'{path}' is not a facet field of this index"),
                )
            })?;
        let docs = self.every(usize::MAX)?;
        let mut vals: Vec<Vec<Val>> = Vec::with_capacity(docs.len());
        for d in docs {
            if let Some(r) = self.row(d)? {
                vals.push(r.values(&f));
            }
        }
        eval::facet(&f, n, bounds, vals.iter().map(Vec::as_slice))
    }

    fn ops(mut self, ops: &[Op]) -> Result<Vec<Answer>> {
        ops.iter()
            .map(|op| {
                Ok(match op {
                    Op::Top { k, scoring } => Answer::Hits(self.top(*k, *scoring)?),
                    Op::All { max } | Op::Every { max } => {
                        let all = self.every(*max)?;
                        let scores = self.scores(&all, false);
                        Answer::Hits(self.order(&all, &scores))
                    }
                    Op::Count => {
                        if self.c.exact() && self.c.keys().is_none() {
                            Answer::Count(match self.c.candidates(&self.snap) {
                                Some(d) => d.len() as u64,
                                None => self.snap.live_docs().len() as u64,
                            })
                        } else {
                            Answer::Count(self.every(usize::MAX)?.len() as u64)
                        }
                    }
                    // Counted over every match, as a copy counts them.
                    Op::Facet { path, n, bounds } => {
                        Answer::Buckets(self.facet(path, *n, bounds.as_deref())?)
                    }
                })
            })
            .collect()
    }
}

fn window_exceeded(max: usize) -> SprigError {
    SprigError::new(
        SprigCode::SearchWindowExceeded,
        format!("the search matched more than search.max_window ({max}) rows"),
    )
}

#[cfg(test)]
mod tests;
