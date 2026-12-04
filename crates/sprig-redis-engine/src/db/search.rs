//! `FT.*` on databases stored on the engine: Redis Search's `VECTOR`
//! fields, searched exactly (`FLAT` semantics, also for `HNSW` indexes).
//!
//! ```text
//! definition   db 0's prefix(S, 0) | str(index name)  -> FT.CREATE's arguments
//! FT.CREATE    db 0 only (Redis: "Cannot create index on db != 0"), one
//!              batch holding the definition's key
//! FT.SEARCH    one read batch: every hash of db 0 under the index's
//!              prefixes at one read view, its schema fields read with
//!              HMGET's rules (expiry, field lifetimes); a hash whose vector
//!              has the wrong size, or whose NUMERIC value isn't a number,
//!              is not a document (Redis's indexing failure)
//!              KNN: the k nearest passing documents by (distance, key);
//!              then SORTBY, then LIMIT; without SORTBY by distance
//!              memory: one document's vector and filter fields at a time,
//!              plus key and rank of the candidates still in reach (k, or
//!              LIMIT's offset + num); a page's fields are read for its
//!              documents only
//!              the query text: at most 64 KiB and 64 levels of `(`/`-`
//! FT.DROPINDEX the definition; DD first deletes the documents with DEL
//!              batches of the normal path (events, waiters, versions)
//! FT.INFO, FT._LIST
//! FT.TAGVALS   one read batch: a TAG field's distinct values over the
//!              documents, lower case unless CASESENSITIVE
//! ```
//!
//! **Row-level security** (SE1784). When the gateway runs a command inside
//! [`with_scope`] with a visibility check (a login row policies on the
//! database bind), a document is a hash the check passes: the search's
//! matches, total, page, sort and full-text statistics (so its scores) come
//! from those alone, `FT.TAGVALS` reads only them, and `FT.INFO` shows no
//! counts. The scope's window (`search.max_window`) bounds what such a
//! search may match before the check: past it the search, and `FT.TAGVALS`,
//! answer the scope's refusal (39827), which doesn't give the number. A key
//! the check can't decide fails the command; nothing is shown unchecked.
//!
//! Definitions sort inside the range `FLUSHDB` deletes, so a flush of
//! database 0 (or `FLUSHALL`) drops the indexes too, as in Redis 8. Nothing
//! is kept beside the hashes: the
//! next search sees every write. The graph from the apply-time vector
//! indexes replaces the scan once it serves Redis sources.

mod query;

pub use query::{TextField, TextFilter, TextHost, TextKind, set_text_host};

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use sprig_proto_redis::Frame;

use super::{EngineDb, failed};
use crate::exec::{self, Cx};
use crate::layout::{Body, KIND_META, Meta, Space, put_str};
use crate::store::{Batch, StoreError, Ticket, Unit};
use query::{Def, Doc, Kind, Refused, fail};

/// The kind the definitions are stored under (inside `FLUSHDB`'s range).
const KIND_SEARCH: u8 = b'S';
/// Hashes read per scan page.
const PAGE: usize = 512;
/// Fewest candidates a [`Keep`] holds before it trims.
const KEEP_SLACK: usize = 1024;
/// Keys deleted per `DEL` batch by `FT.DROPINDEX ... DD`.
const DD_BATCH: usize = 256;

/// The `FT.*` commands the engine runs.
const COMMANDS: &[&str] = &[
    "ft.create",
    "ft.search",
    "ft.info",
    "ft.dropindex",
    "ft._list",
    "ft.tagvals",
];

/// Whether a login may see the hash `key` (its expiry, ms since the epoch,
/// when it has one): `None` when the check can't tell.
pub type DocVisible = Arc<dyn Fn(&[u8], Option<i64>) -> Option<bool> + Send + Sync>;

/// What the `FT.*` commands run inside [`with_scope`] see (see the module
/// docs).
#[derive(Clone)]
pub struct SearchScope {
    /// The login's check of a document's key.
    pub visible: DocVisible,
    /// The most matches (documents for `FT.TAGVALS`) a command may read
    /// before the check; `None`: no bound.
    pub window: Option<usize>,
    /// The reply past the window.
    pub too_many: Frame,
}

impl std::fmt::Debug for SearchScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchScope")
            .field("window", &self.window)
            .finish_non_exhaustive()
    }
}

tokio::task_local! {
    static SCOPE: SearchScope;
}

/// Runs `f` (commands of a login row policies bind) with its `FT.*`
/// commands seeing what `scope` lets through.
pub async fn with_scope<F: Future>(scope: SearchScope, f: F) -> F::Output {
    SCOPE.scope(scope, f).await
}

/// The running command's scope, if any.
fn scope() -> Option<SearchScope> {
    SCOPE.try_with(Clone::clone).ok()
}

/// A document's key the scope's check can't decide.
fn undecided() -> StoreError {
    StoreError::fatal(
        "row-level security couldn't decide whether a document of the search is visible; \
         nothing was shown",
    )
}

/// Whether `name` (lower case) is an `FT.*` command the engine runs.
#[must_use]
pub(crate) fn handles(name: &str) -> bool {
    COMMANDS.contains(&name)
}

fn bulk(s: &str) -> Frame {
    Frame::bulk(Bytes::from(s.to_owned()))
}

fn int(n: usize) -> Frame {
    Frame::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

/// A map in RESP3, pairs in an array in RESP2.
fn map(resp3: bool, pairs: Vec<(Frame, Frame)>) -> Frame {
    if resp3 {
        Frame::Map(pairs)
    } else {
        Frame::Array(pairs.into_iter().flat_map(|(k, v)| [k, v]).collect())
    }
}

fn not_found(name: &[u8]) -> Frame {
    fail(format!(
        "SEARCH_INDEX_NOT_FOUND Index not found: {}",
        String::from_utf8_lossy(name)
    ))
}

/// Documents in key order, the number of hashes that failed indexing and
/// the last failure (its error and key).
type Failures = (usize, Option<(String, Bytes)>);

/// One document a search may return: what ranks it, never its values (the
/// fields a page returns are read for its documents only).
struct Hit {
    key: Bytes,
    /// The distance (KNN).
    score: Option<f64>,
    /// The full-text score (a query with text terms).
    text: Option<f64>,
    /// The `SORTBY` field's value.
    sort: Option<SortKey>,
    /// Its place in key order.
    seq: usize,
}

/// A `SORTBY` value: a number for `NUMERIC`, case-folded text otherwise;
/// missing values sort last.
#[derive(Debug, Clone, PartialEq)]
enum SortKey {
    Num(Option<f64>),
    Text(Option<Vec<u8>>),
}

impl SortKey {
    fn of(def: &Def, i: usize, doc: &Doc) -> Self {
        if matches!(def.fields[i].kind, Kind::Numeric) {
            Self::Num(doc.nums[i])
        } else {
            Self::Text(doc.raw[i].as_ref().map(|x| x.to_ascii_lowercase()))
        }
    }

    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let last = |a: bool, b: bool| match (a, b) {
            (true, false) => Less,
            (false, true) => Greater,
            _ => Equal,
        };
        match (self, o) {
            (Self::Num(Some(x)), Self::Num(Some(y))) => x.total_cmp(y),
            (Self::Text(Some(x)), Self::Text(Some(y))) => x.cmp(y),
            (Self::Num(a), Self::Num(b)) => last(a.is_some(), b.is_some()),
            (Self::Text(a), Self::Text(b)) => last(a.is_some(), b.is_some()),
            _ => Equal,
        }
    }
}

/// The best `cap` of what is pushed, in `cmp`'s order, holding at most
/// about twice that many at a time.
struct Keep<T> {
    cap: usize,
    v: Vec<T>,
}

impl<T> Keep<T> {
    fn new(cap: usize) -> Self {
        Self { cap, v: Vec::new() }
    }

    fn push(&mut self, x: T, cmp: &impl Fn(&T, &T) -> std::cmp::Ordering) {
        if self.cap == 0 {
            return;
        }
        self.v.push(x);
        if self.v.len() >= self.cap.saturating_mul(2).max(KEEP_SLACK) {
            self.v.sort_by(cmp);
            self.v.truncate(self.cap);
        }
    }

    fn finish(mut self, cmp: &impl Fn(&T, &T) -> std::cmp::Ordering) -> Vec<T> {
        self.v.sort_by(cmp);
        self.v.truncate(self.cap);
        self.v
    }
}

impl<U: Unit> EngineDb<U> {
    /// Database 0: where indexes live and what they index.
    fn db0(&self) -> Space {
        self.all.first().copied().unwrap_or(self.space)
    }

    fn def_key(&self, name: &[u8]) -> Bytes {
        let mut b = BytesMut::from(&self.db0().prefix(KIND_SEARCH)[..]);
        put_str(&mut b, name);
        b.freeze()
    }

    /// `cmds` (no `FT.*` among them) on the normal path, boxed: the two
    /// paths call each other.
    fn plain<'a>(
        &'a self,
        cmds: &'a [&'a [Bytes]],
        resp3: bool,
    ) -> Pin<Box<dyn Future<Output = Vec<Frame>> + Send + 'a>> {
        Box::pin(self.run_batch_as(cmds, resp3))
    }

    /// Runs `cmds` of which some are `FT.*` commands: each of those on its
    /// own, the others as batches in between, in order.
    pub(super) async fn run_with_search(&self, cmds: &[&[Bytes]], resp3: bool) -> Vec<Frame> {
        let mut out = Vec::with_capacity(cmds.len());
        let mut start = 0;
        for (i, c) in cmds.iter().enumerate() {
            let name = super::lower(c);
            if !handles(&name) {
                continue;
            }
            if start < i {
                out.extend(self.plain(&cmds[start..i], resp3).await);
            }
            out.push(self.ft(&name, c, resp3).await);
            start = i + 1;
        }
        if start < cmds.len() {
            out.extend(self.plain(&cmds[start..], resp3).await);
        }
        out
    }

    async fn ft(&self, name: &str, a: &[Bytes], resp3: bool) -> Frame {
        let r = match name {
            "ft.create" => self.ft_create(a).await,
            "ft.search" => self.ft_search(a, resp3).await,
            "ft.info" => self.ft_info(a, resp3).await,
            "ft.dropindex" => self.ft_dropindex(a).await,
            "ft._list" => self.ft_list().await,
            "ft.tagvals" => self.ft_tagvals(a).await,
            _ => Ok(Ok(Frame::err("unknown FT command"))),
        };
        match r {
            Ok(Ok(f) | Err(f)) => f,
            Err(e) => failed(&e),
        }
    }

    /// A definition at the batch's view.
    fn load_def<B: Batch>(&self, b: &mut B, name: &[u8]) -> Result<Option<Def>, StoreError> {
        let Some(v) = b.get(&self.def_key(name))? else {
            return Ok(None);
        };
        let args = query::decode_args(&v)
            .ok_or_else(|| StoreError::fatal("malformed search index definition"))?;
        Ok(query::parse_create(&args).ok())
    }

    async fn ft_create(&self, a: &[Bytes]) -> Result<Refused<Frame>, StoreError> {
        if a.len() < 3 {
            return Ok(Ok(Frame::err(
                "wrong number of arguments for 'FT.CREATE' command",
            )));
        }
        if self.space != self.db0() {
            return Ok(Ok(fail("Cannot create index on db != 0")));
        }
        if let Err(f) = query::parse_create(&a[2..]) {
            return Ok(Ok(f));
        }
        let key = self.def_key(&a[1]);
        let mut b = self.unit.begin(vec![key.clone()]).await?;
        if b.get(&key)?.is_some() {
            let _ = b.commit();
            return Ok(Ok(fail("SEARCH_INDEX_EXISTS Index already exists")));
        }
        b.put(key, query::encode_args(&a[2..]))?;
        b.commit()?.durable().await?;
        Ok(Ok(Frame::ok()))
    }

    async fn ft_list(&self) -> Result<Refused<Frame>, StoreError> {
        let p = self.db0().prefix(KIND_SEARCH);
        let end = self.db0().prefix_end(KIND_SEARCH);
        let mut b = self.unit.begin(Vec::new()).await?;
        let rows = b.scan(&p, &end, usize::MAX)?;
        b.commit()?.durable().await?;
        let names = rows
            .iter()
            .filter_map(|(k, _)| crate::layout::get_str(&k[p.len()..]).map(|(n, _)| n))
            .map(|n| Frame::Bulk(Bytes::from(n)))
            .collect();
        Ok(Ok(Frame::Array(names)))
    }

    /// Calls `visit` with every hash of db 0 under `def`'s prefixes that is
    /// a document, in key order: its key, the schema fields `read` marks
    /// (the others `None`; vector, numeric and tag fields are always read,
    /// since they decide whether a hash is a document) and whether the
    /// running command's scope lets the login see it (always, outside a
    /// scope). One document at a time is held. The number of hashes that
    /// failed indexing, with the last failure.
    ///
    /// # Errors
    /// The store's; [`undecided`] for a key the scope's check can't decide.
    fn for_each_doc<B: Batch>(
        &self,
        b: &mut B,
        def: &Def,
        now: i64,
        read: &[bool],
        visit: &mut dyn FnMut(Bytes, Doc, bool),
    ) -> Result<Failures, StoreError> {
        let scope = scope();
        let space = self.db0();
        let meta0 = space.prefix(KIND_META);
        let meta_end = {
            let mut e = meta0.clone();
            if let Some(last) = e.last_mut() {
                *last += 1;
            }
            e
        };
        let mut failures = 0;
        let mut last_failure = None;
        let wanted: Vec<usize> = (0..def.fields.len())
            .filter(|&i| {
                read.get(i).copied().unwrap_or(false)
                    || matches!(
                        def.fields[i].kind,
                        Kind::Vector(_) | Kind::Numeric | Kind::Tag { .. }
                    )
            })
            .collect();
        let mut hmget: Vec<Bytes> = Vec::with_capacity(wanted.len() + 2);
        hmget.push(Bytes::from_static(b"hmget"));
        hmget.push(Bytes::new());
        hmget.extend(wanted.iter().map(|&i| def.fields[i].identifier.clone()));
        let mut uids = Vec::new();
        for prefix in def.scan_prefixes() {
            let mut start = meta0.clone();
            start.extend_from_slice(&escaped(&prefix));
            let end = if prefix.is_empty() {
                meta_end.clone()
            } else {
                sprig_engine::keys::prefix_end(&start).unwrap_or_else(|| meta_end.clone())
            };
            let mut from = start;
            loop {
                let rows = b.scan(&from, &end, PAGE)?;
                let Some((last, _)) = rows.last() else { break };
                from = last.to_vec();
                from.push(0);
                let full = rows.len() == PAGE;
                for (k, v) in rows {
                    let Some(m) = Meta::decode(&v) else { continue };
                    if m.expired(now) || !matches!(m.body, Body::Hash(_)) {
                        continue;
                    }
                    let Some(key) = space.meta_user_key(&k) else {
                        continue;
                    };
                    let key = Bytes::from(key);
                    let seen = match &scope {
                        None => true,
                        Some(sc) => (sc.visible)(&key, m.exp).ok_or_else(undecided)?,
                    };
                    hmget[1] = key.clone();
                    let mut cx = Cx {
                        b: &mut *b,
                        space,
                        now,
                        all: &self.all,
                        uids: &mut uids,
                        resp3: false,
                        touched: Vec::new(),
                        events: Vec::new(),
                    };
                    let Frame::Array(vals) = exec::run(&mut cx, "hmget", &hmget)? else {
                        continue;
                    };
                    let mut raw: Vec<Option<Bytes>> = vec![None; def.fields.len()];
                    for (&i, f) in wanted.iter().zip(vals) {
                        if let Frame::Bulk(x) = f {
                            raw[i] = Some(x);
                        }
                    }
                    if let Some(e) = query::index_error(def, &raw) {
                        failures += 1;
                        last_failure = Some((e, key));
                        continue;
                    }
                    visit(key, Doc::new(def, raw), seen);
                }
                if !full {
                    break;
                }
            }
        }
        Ok((failures, last_failure))
    }

    /// A hash's fields as `HGETALL` gives them (RESP2 pairs).
    fn all_fields<B: Batch>(
        &self,
        b: &mut B,
        key: &Bytes,
        now: i64,
    ) -> Result<Vec<(Bytes, Bytes)>, StoreError> {
        let mut uids = Vec::new();
        let mut cx = Cx {
            b,
            space: self.db0(),
            now,
            all: &self.all,
            uids: &mut uids,
            resp3: false,
            touched: Vec::new(),
            events: Vec::new(),
        };
        let r = exec::run(
            &mut cx,
            "hgetall",
            &[Bytes::from_static(b"hgetall"), key.clone()],
        )?;
        // A map (a flat array in RESP2), or pairs in an array.
        let pairs: Vec<(Frame, Frame)> = match r {
            Frame::Map(m) => m,
            Frame::Array(v) => {
                let mut it = v.into_iter();
                std::iter::from_fn(|| Some((it.next()?, it.next()?))).collect()
            }
            _ => Vec::new(),
        };
        Ok(pairs
            .into_iter()
            .filter_map(|p| match p {
                (Frame::Bulk(f), Frame::Bulk(x)) => Some((f, x)),
                _ => None,
            })
            .collect())
    }

    async fn ft_search(&self, a: &[Bytes], resp3: bool) -> Result<Refused<Frame>, StoreError> {
        if a.len() < 3 {
            return Ok(Ok(Frame::err(
                "wrong number of arguments for 'FT.SEARCH' command",
            )));
        }
        let opts = match query::parse_opts(&a[3..]) {
            Ok(o) => o,
            Err(f) => return Ok(Ok(f)),
        };
        let mut b = self.unit.begin(Vec::new()).await?;
        let now = self.unit.now_ms();
        let Some(def) = self.load_def(&mut b, &a[1])? else {
            let _ = b.commit();
            return Ok(Ok(not_found(&a[1])));
        };
        let cx = query::Ctx {
            def: &def,
            params: &opts.params,
            dialect: opts.dialect,
        };
        let q = match query::parse_query(&a[2], &cx) {
            Ok(q) => q,
            Err(f) => {
                let _ = b.commit();
                return Ok(Ok(f));
            }
        };
        // SORTBY names a schema field or the KNN score.
        let score_name = q.knn.as_ref().map(|k| k.alias.clone());
        let sort = match &opts.sortby {
            None => None,
            Some((f, asc)) if score_name.as_ref() == Some(f) => Some((None, *asc)),
            Some((f, asc)) => {
                let Some((i, _)) = def.field(f) else {
                    let _ = b.commit();
                    return Ok(Ok(fail(format!(
                        "SEARCH_PROP_NOT_FOUND Property `{}` not loaded nor in schema",
                        String::from_utf8_lossy(f)
                    ))));
                };
                Some((Some(i), *asc))
            }
        };
        // Only the vector, filter and sort fields are read per document,
        // and only the candidates that can still be returned are held: the
        // k nearest (KNN), else the first offset + num in the result order.
        let mut read = vec![false; def.fields.len()];
        if let Some((Some(i), _)) = sort {
            read[i] = true;
        }
        // Full-text terms read the TEXT fields too, and every match is held
        // until the scan ends (scores need the whole index's statistics).
        let text_q = match &q.filter {
            query::Filter::Text(t) => {
                for (i, f) in def.fields.iter().enumerate() {
                    if matches!(f.kind, Kind::Text) {
                        read[i] = true;
                    }
                }
                Some(t.0.clone())
            }
            _ => None,
        };
        let mut text_hits: Vec<(Hit, Vec<u32>)> = Vec::new();
        let by_score =
            |x: &Hit, y: &Hit| cmp_score(x.score, y.score).then_with(|| x.key.cmp(&y.key));
        let directed = |x: &Hit, y: &Hit| {
            let o = match sort {
                Some((None, _)) => cmp_score(x.score, y.score),
                Some((Some(_), _)) => match (&x.sort, &y.sort) {
                    (Some(a), Some(b)) => a.cmp(b),
                    _ => std::cmp::Ordering::Equal,
                },
                None => std::cmp::Ordering::Equal,
            };
            if sort.is_some_and(|(_, asc)| !asc) {
                o.reverse()
            } else {
                o
            }
        };
        let in_order = |x: &Hit, y: &Hit| directed(x, y).then(x.seq.cmp(&y.seq));
        let window = opts.offset.saturating_add(opts.num);
        let mut keep = Keep::new(q.knn.as_ref().map_or(window, |k| k.k));
        let mut matched = 0usize;
        // Matches the login may not see (inside a scope): counted for the
        // window only; they take no part in the result or the statistics.
        let mut hidden = 0usize;
        let mut seq = 0usize;
        let knn = q.knn.as_ref();
        self.for_each_doc(&mut b, &def, now, &read, &mut |key, doc, seen| {
            if !seen {
                let m = match &text_q {
                    Some(t) => t.matches(&doc.raw).is_some(),
                    None => doc.passes(&def, &q.filter),
                };
                hidden += usize::from(m);
                return;
            }
            seq += 1;
            if let Some(t) = &text_q {
                t.observe(&doc.raw);
                if let Some(st) = t.matches(&doc.raw) {
                    matched += 1;
                    let h = Hit {
                        key,
                        score: None,
                        text: None,
                        sort: sort
                            .and_then(|(f, _)| f)
                            .map(|i| SortKey::of(&def, i, &doc)),
                        seq,
                    };
                    text_hits.push((h, st));
                }
                return;
            }
            if !doc.passes(&def, &q.filter) {
                return;
            }
            let score = match knn {
                Some(k) => {
                    let Kind::Vector(spec) = &def.fields[k.field].kind else {
                        return;
                    };
                    let Some(v) = doc.raw.get(k.field).and_then(Option::as_ref) else {
                        return;
                    };
                    let v = query::floats(v, spec.elem);
                    Some(query::distance(spec.metric, spec.elem, &k.query, &v))
                }
                None => None,
            };
            matched += 1;
            let h = Hit {
                key,
                score,
                text: None,
                sort: sort
                    .and_then(|(f, _)| f)
                    .map(|i| SortKey::of(&def, i, &doc)),
                seq,
            };
            if knn.is_some() {
                keep.push(h, &by_score);
            } else {
                keep.push(h, &in_order);
            }
        })?;
        if let Some(sc) = scope()
            && sc
                .window
                .is_some_and(|w| matched.saturating_add(hidden) > w)
        {
            let _ = b.commit();
            return Ok(Ok(sc.too_many));
        }
        let (total, hits) = if let Some(t) = &text_q {
            // Best score first (then key order), unless SORTBY says otherwise.
            let stats: Vec<Vec<u32>> = text_hits.iter().map(|(_, s)| s.clone()).collect();
            let scores = t.scores(&stats);
            let mut hits: Vec<Hit> = text_hits
                .into_iter()
                .zip(scores)
                .map(|((mut h, _), sc)| {
                    h.text = Some(sc);
                    h
                })
                .collect();
            if sort.is_some() {
                hits.sort_by(&in_order);
            } else {
                hits.sort_by(|x, y| {
                    y.text
                        .unwrap_or(0.0)
                        .total_cmp(&x.text.unwrap_or(0.0))
                        .then(x.seq.cmp(&y.seq))
                });
            }
            (matched, hits)
        } else if knn.is_some() {
            let mut hits = keep.finish(&by_score);
            if sort.is_some() {
                hits.sort_by(&directed);
            }
            (hits.len(), hits)
        } else {
            (matched, keep.finish(&in_order))
        };
        let page: Vec<Hit> = hits.into_iter().skip(opts.offset).take(opts.num).collect();
        let mut rows = Vec::with_capacity(page.len());
        for h in page {
            let fields: Vec<(Bytes, Frame)> = if opts.nocontent {
                Vec::new()
            } else {
                self.output_fields(&mut b, &def, &opts, &h, score_name.as_ref(), now)?
            };
            rows.push((h, fields));
        }
        b.commit()?.durable().await?;
        Ok(Ok(search_reply(resp3, total, rows, &opts, q.knn.is_some())))
    }

    /// The fields one hit returns: `RETURN`'s (those present), else the
    /// score and every field of the hash.
    fn output_fields<B: Batch>(
        &self,
        b: &mut B,
        def: &Def,
        opts: &query::Opts,
        h: &Hit,
        score_name: Option<&Bytes>,
        now: i64,
    ) -> Result<Vec<(Bytes, Frame)>, StoreError> {
        let score = h.score.map(|s| bulk(&query::fmt_g12(s)));
        let mut out = Vec::new();
        if let Some(ret) = &opts.ret {
            let all = self.all_fields(b, &h.key, now)?;
            for (f, alias) in ret {
                if score_name == Some(f) {
                    if let Some(s) = &score {
                        out.push((alias.clone(), s.clone()));
                    }
                    continue;
                }
                let id = def
                    .field(f)
                    .map_or_else(|| f.clone(), |(_, x)| x.identifier.clone());
                if let Some((_, v)) = all.iter().find(|(k, _)| *k == id) {
                    out.push((alias.clone(), Frame::Bulk(v.clone())));
                }
            }
        } else {
            if let (Some(n), Some(s)) = (score_name, score) {
                out.push((n.clone(), s));
            }
            for (k, v) in self.all_fields(b, &h.key, now)? {
                out.push((k, Frame::Bulk(v)));
            }
        }
        Ok(out)
    }

    async fn ft_info(&self, a: &[Bytes], resp3: bool) -> Result<Refused<Frame>, StoreError> {
        let Some(name) = a.get(1) else {
            return Ok(Ok(Frame::err(
                "wrong number of arguments for 'FT.INFO' command",
            )));
        };
        let mut b = self.unit.begin(Vec::new()).await?;
        let now = self.unit.now_ms();
        let Some(def) = self.load_def(&mut b, name)? else {
            let _ = b.commit();
            return Ok(Ok(not_found(name)));
        };
        let (mut docs, mut records) = (0usize, 0usize);
        let read = vec![true; def.fields.len()];
        // A login row policies bind sees no counts (they'd count documents
        // it may not see).
        let bound = scope().is_some();
        let (failures, last) = if bound {
            (0, None)
        } else {
            self.for_each_doc(&mut b, &def, now, &read, &mut |_, d, _| {
                docs += 1;
                records += d.raw.iter().filter(|v| v.is_some()).count();
            })?
        };
        let count = |n: usize| if bound { Frame::null() } else { int(n) };
        b.commit()?.durable().await?;
        let (last_err, last_key) = last.map_or_else(
            || (bulk("N/A"), bulk("N/A")),
            |(e, k)| (bulk(&e), Frame::Bulk(k)),
        );
        let definition = map(
            resp3,
            vec![
                (bulk("key_type"), bulk("HASH")),
                (
                    bulk("prefixes"),
                    Frame::Array(def.prefixes.iter().cloned().map(Frame::Bulk).collect()),
                ),
                (bulk("default_score"), bulk("1")),
                (bulk("indexes_all"), bulk("false")),
            ],
        );
        let errors = map(
            resp3,
            vec![
                (bulk("indexing failures"), count(failures)),
                (bulk("last indexing error"), last_err),
                (bulk("last indexing error key"), last_key),
                (bulk("background indexing status"), bulk("OK")),
            ],
        );
        let info = vec![
            (bulk("index_name"), Frame::Bulk(name.clone())),
            (bulk("index_options"), Frame::Array(Vec::new())),
            (bulk("index_definition"), definition),
            (
                bulk("attributes"),
                Frame::Array(def.fields.iter().map(query::attribute_info).collect()),
            ),
            (bulk("num_docs"), count(docs)),
            (bulk("max_doc_id"), count(docs)),
            (bulk("num_terms"), count(0)),
            (bulk("num_records"), count(records)),
            (bulk("hash_indexing_failures"), count(failures)),
            (bulk("indexing"), int(0)),
            (bulk("percent_indexed"), bulk("1")),
            (bulk("Index Errors"), errors),
        ];
        Ok(Ok(map(resp3, info)))
    }

    /// `FT.TAGVALS idx field`: the TAG field's distinct values over the
    /// documents (the ones the scope lets the login see), lower case
    /// unless the field is `CASESENSITIVE`, in byte order.
    async fn ft_tagvals(&self, a: &[Bytes]) -> Result<Refused<Frame>, StoreError> {
        let (Some(name), Some(field), 3) = (a.get(1), a.get(2), a.len()) else {
            return Ok(Ok(Frame::err(
                "wrong number of arguments for 'FT.TAGVALS' command",
            )));
        };
        let mut b = self.unit.begin(Vec::new()).await?;
        let now = self.unit.now_ms();
        let Some(def) = self.load_def(&mut b, name)? else {
            let _ = b.commit();
            return Ok(Ok(not_found(name)));
        };
        let Some((i, f)) = def.field(field) else {
            let _ = b.commit();
            return Ok(Ok(fail(format!(
                "SEARCH_PROP_NOT_FOUND Property `{}` not loaded nor in schema",
                String::from_utf8_lossy(field)
            ))));
        };
        let Kind::Tag {
            sep,
            case_sensitive,
        } = f.kind
        else {
            let _ = b.commit();
            return Ok(Ok(fail(format!(
                "SEARCH_WRONG_FIELD_TYPE Field `{}` is not a TAG field",
                String::from_utf8_lossy(field)
            ))));
        };
        let mut read = vec![false; def.fields.len()];
        read[i] = true;
        let mut values = std::collections::BTreeSet::new();
        let mut docs = 0usize;
        self.for_each_doc(&mut b, &def, now, &read, &mut |_, doc, seen| {
            docs += 1;
            if !seen {
                return;
            }
            let Some(v) = doc.raw.get(i).and_then(Option::as_ref) else {
                return;
            };
            for t in v.split(|c| *c == sep) {
                let t = t.trim_ascii();
                if t.is_empty() {
                    continue;
                }
                values.insert(if case_sensitive {
                    t.to_vec()
                } else {
                    t.to_ascii_lowercase()
                });
            }
        })?;
        b.commit()?.durable().await?;
        if let Some(sc) = scope()
            && sc.window.is_some_and(|w| docs > w)
        {
            return Ok(Ok(sc.too_many));
        }
        Ok(Ok(Frame::Array(
            values
                .into_iter()
                .map(|v| Frame::Bulk(Bytes::from(v)))
                .collect(),
        )))
    }

    async fn ft_dropindex(&self, a: &[Bytes]) -> Result<Refused<Frame>, StoreError> {
        let Some(name) = a.get(1) else {
            return Ok(Ok(Frame::err(
                "wrong number of arguments for 'FT.DROPINDEX' command",
            )));
        };
        let dd = match a.get(2) {
            None => false,
            Some(x) if x.eq_ignore_ascii_case(b"DD") => true,
            Some(_) => return Ok(Ok(reply_syntax())),
        };
        let key = self.def_key(name);
        let mut b = self.unit.begin(vec![key.clone()]).await?;
        let now = self.unit.now_ms();
        let Some(def) = self.load_def(&mut b, name)? else {
            let _ = b.commit();
            return Ok(Ok(not_found(name)));
        };
        let docs = if dd {
            let mut keys = Vec::new();
            self.for_each_doc(&mut b, &def, now, &[], &mut |k, _, _| keys.push(k))?;
            keys
        } else {
            Vec::new()
        };
        b.delete(key)?;
        b.commit()?.durable().await?;
        // The documents go through the normal path, in database 0.
        for chunk in docs.chunks(DD_BATCH) {
            let mut del: Vec<Bytes> = Vec::with_capacity(chunk.len() + 1);
            del.push(Bytes::from_static(b"del"));
            del.extend(chunk.iter().cloned());
            let r = if self.space == self.db0() {
                self.plain(&[&del[..]], false).await
            } else {
                let sel = [Bytes::from_static(b"select"), Bytes::from_static(b"0")];
                let cmds: [&[Bytes]; 2] = [&sel, &del];
                self.exec_watched(&cmds, &[], false)
                    .await
                    .unwrap_or_default()
            };
            if let Some(e) = r.into_iter().find(Frame::is_error) {
                return Ok(Ok(e));
            }
        }
        Ok(Ok(Frame::ok()))
    }
}

fn reply_syntax() -> Frame {
    sprig_redis::reply::syntax()
}

/// Distances in order, `NaN` (a cosine with a zero vector) last.
fn cmp_score(a: Option<f64>, b: Option<f64>) -> std::cmp::Ordering {
    let k = |x: Option<f64>| x.filter(|v| !v.is_nan());
    match (k(a), k(b)) {
        (Some(x), Some(y)) => x.total_cmp(&y),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

/// `str(prefix)` without its terminator: a prefix of every key's
/// [`put_str`] that starts with `prefix`.
fn escaped(prefix: &[u8]) -> Vec<u8> {
    let mut b = BytesMut::new();
    put_str(&mut b, prefix);
    let mut v = b.to_vec();
    v.truncate(v.len() - 2);
    v
}

/// `FT.SEARCH`'s reply.
fn search_reply(
    resp3: bool,
    total: usize,
    rows: Vec<(Hit, Vec<(Bytes, Frame)>)>,
    opts: &query::Opts,
    knn: bool,
) -> Frame {
    // A KNN hit's document score is 0, as Redis gives it.
    let doc_score = |h: &Hit| match h.text {
        Some(s) => bulk(&query::fmt_g12(s)),
        None => bulk(if knn { "0" } else { "1" }),
    };
    if resp3 {
        let results = rows
            .into_iter()
            .map(|(h, fields)| {
                let mut m = vec![(bulk("id"), Frame::Bulk(h.key.clone()))];
                if opts.withscores {
                    m.push((
                        bulk("score"),
                        Frame::Double(h.text.unwrap_or(if knn { 0.0 } else { 1.0 })),
                    ));
                }
                if !opts.nocontent {
                    m.push((
                        bulk("extra_attributes"),
                        Frame::Map(
                            fields
                                .into_iter()
                                .map(|(k, v)| (Frame::Bulk(k), v))
                                .collect(),
                        ),
                    ));
                }
                m.push((bulk("values"), Frame::Array(Vec::new())));
                Frame::Map(m)
            })
            .collect();
        return Frame::Map(vec![
            (bulk("attributes"), Frame::Array(Vec::new())),
            (bulk("format"), bulk("STRING")),
            (bulk("results"), Frame::Array(results)),
            (bulk("total_results"), int(total)),
            (bulk("warning"), Frame::Array(Vec::new())),
        ]);
    }
    let mut out = vec![int(total)];
    for (h, fields) in rows {
        out.push(Frame::Bulk(h.key.clone()));
        if opts.withscores {
            out.push(doc_score(&h));
        }
        if !opts.nocontent {
            out.push(Frame::Array(
                fields
                    .into_iter()
                    .flat_map(|(k, v)| [Frame::Bulk(k), v])
                    .collect(),
            ));
        }
    }
    Frame::Array(out)
}

#[cfg(test)]
mod tests;
