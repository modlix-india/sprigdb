//! Text and search indexes of MongoDB collections stored on the engine:
//! the same apply-time full-text index as a table's (files, worker, log
//! floor, postings), fed by the same dispatcher from the collection's
//! document prefix (`rows_prefix(tenant, object, 0)`), as the vector graphs
//! of collections are (`engine::vector::docs`): only the extraction and the
//! words differ (SE1063).
//!
//! - **Extraction.** The strings at the index's paths (every string of the
//!   document for `$**` / `dynamic`), arrays and nested documents walked,
//!   each path's words after the previous one's with the column gap.
//! - **Words** are MongoDB's `$text` words: lowercased, the language's stop
//!   words left out, stemmed (Snowball), diacritics folded, any length
//!   ([`MongoFold`], from `sprig_search::mongo_score`); language `none`
//!   doesn't stem. A word is a run of letters, digits and `_` (MongoDB also
//!   keeps `'` inside a word).
//! - **Where.** On the node that searches, built the first time a search
//!   or `createIndexes` needs it, kept in this module's registry (not the
//!   SQL tables' one, so a SQL DDL statement never drops it), dropped when
//!   the collection's record no longer names it (the docstore tells the
//!   host).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use bson::{Bson, Document, doc};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sprig_common::Result;
use sprig_engine::UnitId;
use sprig_engine::row::record::RowSchema;
use sprig_search::innodb::{Analyzer, COLUMN_GAP, Fold, Parser, Rules, Tok};
use sprig_search::mongo_score::MongoTextScore;

use sprig_doc::docstore::text::{
    TextCheck, TextFound, TextHost, TextIndexMeta, TextQuery, TextSpec,
};
use sprig_proto_mongo::errors::{MongoError, code};

use super::{FtDef, FtIndex, Manager, Phase, lock};
use crate::engine::layout::Layout;

/// The term every stop word folds to (never indexed).
const STOP: &str = "\u{1}";
/// The longest indexed word, in characters.
const MAX_WORD: usize = 255;

/// What a collection's index reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DocText {
    /// Dotted paths of the strings indexed (none with `all`).
    pub paths: Vec<String>,
    /// Every string of the document (`$**`, `dynamic: true`).
    pub all: bool,
    /// The words' language (`english`, `none`, ...).
    pub language: String,
    /// The index's slot in the collection: a new definition never reuses
    /// one, so a replaced index is built again.
    pub slot: u32,
}

/// MongoDB's `$text` words as terms.
pub(crate) struct MongoFold(Mutex<MongoTextScore>);

impl std::fmt::Debug for MongoFold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MongoFold")
    }
}

impl Fold for MongoFold {
    fn term(&self, word: &str) -> String {
        if word == STOP {
            return STOP.to_owned();
        }
        lock(&self.0)
            .word_term(word)
            .unwrap_or_else(|| STOP.to_owned())
    }
}

impl DocText {
    /// The index's analyzer: MongoDB's words, any length, stop words out.
    pub(crate) fn analyzer(&self) -> Result<Analyzer> {
        let s = MongoTextScore::new(&self.language, "")?;
        Ok(Analyzer::new(
            Rules {
                min: 1,
                max: MAX_WORD,
                stopwords: vec![STOP.to_owned()],
                parser: Parser::Words,
            },
            Arc::new(MongoFold(Mutex::new(s))),
        ))
    }

    /// The words of a stored document (`header | BSON`).
    pub(crate) fn tokens(&self, an: &Analyzer, row: &Bytes) -> Vec<Tok> {
        let mut toks = Vec::new();
        let Ok(d) = Document::from_reader(&mut sprig_doc::docstore::layout::doc_bson(row)) else {
            return toks;
        };
        let mut pos = 0u32;
        for text in self.strings(&d) {
            pos = an.tokens(text, pos, &mut toks) + COLUMN_GAP;
        }
        toks
    }

    /// The strings of `d` this index reads, path by path.
    pub(crate) fn strings<'a>(&self, d: &'a Document) -> Vec<&'a str> {
        let mut out = Vec::new();
        if self.all {
            every_string(d, true, &mut out);
        } else {
            for p in &self.paths {
                strings_at(d, p, &mut out);
            }
        }
        out
    }
}

/// Every string at dotted `path` of `d`, through arrays.
fn strings_at<'a>(d: &'a Document, path: &str, out: &mut Vec<&'a str>) {
    let (head, rest) = match path.split_once('.') {
        Some((h, r)) => (h, Some(r)),
        None => (path, None),
    };
    let Some(v) = d.get(head) else {
        return;
    };
    walk(v, rest, out);
}

fn walk<'a>(v: &'a Bson, rest: Option<&str>, out: &mut Vec<&'a str>) {
    match (v, rest) {
        (Bson::String(s), None) => out.push(s),
        (Bson::Array(a), _) => {
            for x in a {
                walk(x, rest, out);
            }
        }
        (Bson::Document(d), Some(r)) => strings_at(d, r, out),
        _ => {}
    }
}

/// Every string of `d`, depth first; `top`: leave out SprigDB's hidden
/// fields and a top-level `language` string (MongoDB's language override).
fn every_string<'a>(d: &'a Document, top: bool, out: &mut Vec<&'a str>) {
    for (k, v) in d {
        if top && (k.starts_with("__sprig") || (k == "language" && matches!(v, Bson::String(_)))) {
            continue;
        }
        every_value(v, out);
    }
}

fn every_value<'a>(v: &'a Bson, out: &mut Vec<&'a str>) {
    match v {
        Bson::String(s) => out.push(s),
        Bson::Array(a) => a.iter().for_each(|x| every_value(x, out)),
        Bson::Document(d) => every_string(d, false, out),
        _ => {}
    }
}

/// A collection's documents have no column layout.
pub(crate) fn empty_layout() -> Result<Layout> {
    Ok(Layout {
        current: RowSchema::new(0, Vec::new())?,
        older: Vec::new(),
        row_gen: 0,
        restart_counter: false,
        next: None,
    })
}

/// Collection indexes by (tenant, object).
type Registry = Mutex<HashMap<(u64, u32), Vec<Arc<FtIndex>>>>;

/// The node's indexes of collections, by (tenant, object).
fn registry() -> &'static Registry {
    static R: OnceLock<Registry> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

/// An index reopened from disk at start.
pub(crate) fn recovered(ix: Arc<FtIndex>) {
    lock(registry())
        .entry((ix.def.tenant, ix.def.object))
        .or_default()
        .push(ix);
}

fn def_of(tenant: u64, object: u32, name: &str, t: &DocText) -> FtDef {
    FtDef {
        tenant,
        object,
        row_gen: 0,
        key: format!("{name}#{}", t.slot),
        cols: Vec::new(),
        pk: Vec::new(),
        collation: String::new(),
        min: 1,
        max: MAX_WORD,
        stopwords: true,
        ngram: None,
        generation: 0,
        first: String::new(),
        search: true,
        doc: Some(t.clone()),
        shard: 0,
    }
}

/// The index `name` of collection `object` reading `t` (made, and its
/// build started, when missing), ready for a search covering the unit's
/// commits up to now.
///
/// # Errors
/// The index couldn't be made or failed; its build or the wait timed out.
pub(crate) fn index(
    m: &Arc<Manager>,
    tenant: u64,
    object: u32,
    name: &str,
    t: &DocText,
) -> Result<Arc<FtIndex>> {
    let mut want = def_of(tenant, object, name, t);
    let ix = {
        let mut r = lock(registry());
        let list = r.entry((tenant, object)).or_default();
        let usable = |x: &FtIndex| match x.handle.phase() {
            Phase::Ready | Phase::Building => true,
            Phase::Failed(_) => !x.handle.retry_due(),
            Phase::Stopped => false,
        };
        if let Some(x) = list.iter().find(|x| x.def.same(&want) && usable(x)) {
            Arc::clone(x)
        } else {
            let (old, rest): (Vec<_>, Vec<_>) = std::mem::take(list)
                .into_iter()
                .partition(|x| x.def.same(&want));
            *list = rest;
            want.generation = old.iter().map(|x| x.def.generation + 1).max().unwrap_or(0);
            let made = m.create(want, empty_layout()?);
            if let Ok(ix) = &made {
                list.push(Arc::clone(ix));
            }
            drop(r);
            for x in &old {
                m.drop_index(x);
            }
            made?
        }
    };
    Ok(ix)
}

/// Collection `object` now has exactly the indexes `keep` (name, what it
/// reads); the others are dropped with their files and floors.
pub(crate) fn retain(m: &Manager, tenant: u64, object: u32, keep: &[(String, DocText)]) {
    let wants: Vec<FtDef> = keep
        .iter()
        .map(|(n, t)| def_of(tenant, object, n, t))
        .collect();
    let mut r = lock(registry());
    let Some(list) = r.get_mut(&(tenant, object)) else {
        return;
    };
    let (stay, go): (Vec<_>, Vec<_>) = std::mem::take(list)
        .into_iter()
        .partition(|x| wants.iter().any(|w| x.def.same(w)));
    *list = stay;
    if list.is_empty() {
        r.remove(&(tenant, object));
    }
    drop(r);
    for x in go {
        m.drop_index(&x);
    }
}

/// Takes every collection index of `unit` out of the registry (this node's
/// replica of the unit left it; the caller drops them).
pub(crate) fn take_unit(unit: UnitId) -> Vec<Arc<FtIndex>> {
    let mut r = lock(registry());
    let mut out = Vec::new();
    for list in r.values_mut() {
        let (gone, stay): (Vec<_>, Vec<_>) = std::mem::take(list)
            .into_iter()
            .partition(|x| x.def.unit() == unit);
        *list = stay;
        out.extend(gone);
    }
    r.retain(|_, list| !list.is_empty());
    out
}

/// Whether the registry holds a collection index of `unit`.
pub(crate) fn holds_unit(unit: UnitId) -> bool {
    lock(registry())
        .values()
        .any(|list| list.iter().any(|x| x.def.unit() == unit))
}

/// Drops every collection index of `tenant` (the tenant left the node).
pub(crate) fn forget_tenant(m: &Manager, tenant: u64) {
    let gone: Vec<Arc<FtIndex>> = {
        let mut r = lock(registry());
        let keys: Vec<(u64, u32)> = r.keys().filter(|(t, _)| *t == tenant).copied().collect();
        keys.into_iter()
            .filter_map(|k| r.remove(&k))
            .flatten()
            .collect()
    };
    for x in gone {
        m.drop_index(&x);
    }
}

// ---------------------------------------------------------------------------
// The document store's host (`$text`).

/// The node's full-text indexes of collections, as the document store asks
/// for them ([`TextHost`]).
#[derive(Debug, Default)]
pub(crate) struct DocTexts;

fn mongo_err(e: &sprig_common::SprigError) -> MongoError {
    let c = match e.kind {
        sprig_common::ErrorKind::Sprig(c) => i32::from(c.number()),
        _ => code::INTERNAL_ERROR,
    };
    MongoError::new(c, e.message.clone())
}

fn spec_of(ix: &TextIndexMeta) -> DocText {
    let s = ix.spec_for_host();
    DocText {
        paths: s.paths,
        all: s.all,
        language: s.language,
        slot: s.slot,
    }
}

/// `$text`'s parts: words that score, phrases that must appear, words and
/// phrases that must not.
#[derive(Debug, Default)]
struct Parts {
    words: Vec<String>,
    phrases: Vec<String>,
    not_words: Vec<String>,
    not_phrases: Vec<String>,
}

fn parts_of(search: &str) -> Parts {
    use sprig_search::query::{SearchQuery as Q, parse_mongo_text};
    let mut p = Parts::default();
    let Q::Bool {
        must,
        should,
        must_not,
        ..
    } = parse_mongo_text(search)
    else {
        return p;
    };
    for q in must.iter().chain(&should) {
        match q {
            Q::Match { text, .. } => p.words.push(text.clone()),
            Q::Phrase { text, .. } => p.phrases.push(text.clone()),
            _ => {}
        }
    }
    for q in &must_not {
        match q {
            Q::Match { text, .. } => p.not_words.push(text.clone()),
            Q::Phrase { text, .. } => p.not_phrases.push(text.clone()),
            _ => {}
        }
    }
    p
}

/// The searchable terms of `texts` under `an`.
fn terms(an: &Analyzer, texts: &[String]) -> Vec<String> {
    let mut toks = Vec::new();
    for t in texts {
        an.tokens(t, 0, &mut toks);
    }
    toks.into_iter()
        .map(|t| t.term)
        .filter(|t| !t.starts_with(sprig_search::innodb::UNINDEXED))
        .collect()
}

impl TextHost for DocTexts {
    #[allow(clippy::too_many_lines)]
    fn search(
        &self,
        tenant: u64,
        object: u32,
        ix: &TextIndexMeta,
        q: &TextQuery,
    ) -> std::result::Result<TextFound, MongoError> {
        if q.case_sensitive || q.diacritic_sensitive {
            return Err(MongoError::new(
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                "$caseSensitive and $diacriticSensitive aren't supported on collections stored on the SprigDB engine yet",
            ));
        }
        let language = q.language.clone().unwrap_or_else(|| ix.language.clone());
        // The query's language must be known (MongoDB: 17262).
        MongoTextScore::new(&language, "").map_err(|e| {
            MongoError::new(
                17262,
                format!("language override unsupported: {language} ({})", e.message),
            )
        })?;
        let m = super::manager().ok_or_else(|| {
            MongoError::new(
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                "the node's full-text indexes didn't start",
            )
        })?;
        let spec = spec_of(ix);
        let fx = index(m, tenant, object, &ix.name, &spec).map_err(|e| mongo_err(&e))?;
        let wait = || -> Result<()> {
            if fx.handle.phase() == Phase::Building {
                fx.handle.wait_built(super::BUILD_WAIT)?;
            }
            fx.ready(m.dispatcher())
        };
        let on_runtime = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        if on_runtime {
            tokio::task::block_in_place(wait)
        } else {
            wait()
        }
        .map_err(|e| mongo_err(&e))?;
        let parts = parts_of(&q.search);
        let an = &fx.kind.an;
        let pos: Vec<String> = terms(an, &parts.words)
            .into_iter()
            .chain(terms(an, &parts.phrases))
            .collect();
        let snap = fx.kind.store.snapshot();
        let mut docs: Vec<sprig_search::innodb::DocId> = pos
            .iter()
            .flat_map(|t| {
                sprig_search::innodb::Postings::docs(&snap, t)
                    .into_iter()
                    .map(|x| x.0)
            })
            .collect();
        docs.sort_unstable();
        docs.dedup();
        let keys: Vec<Vec<u8>> = snap
            .hits_of(&docs)
            .into_iter()
            .flatten()
            .map(|h| h.key)
            .collect();
        // Each document read back: MongoDB's rules, then its score.
        let weights = ix.weights.clone();
        let all = ix.all;
        let check_an = fx.kind.an.clone();
        let positive: std::collections::HashSet<String> = pos.into_iter().collect();
        let not: std::collections::HashSet<String> =
            terms(&check_an, &parts.not_words).into_iter().collect();
        let phrases: Vec<String> = parts.phrases.iter().map(|p| p.to_lowercase()).collect();
        let not_phrases: Vec<String> = parts.not_phrases.iter().map(|p| p.to_lowercase()).collect();
        let scorer =
            Mutex::new(MongoTextScore::new(&language, &q.search).map_err(|e| mongo_err(&e))?);
        let check: TextCheck = Arc::new(move |d: &Document| {
            let texts: Vec<String> = spec.strings(d).into_iter().map(str::to_owned).collect();
            let have: std::collections::HashSet<String> =
                terms(&check_an, &texts).into_iter().collect();
            if !positive.iter().any(|t| have.contains(t)) || not.iter().any(|t| have.contains(t)) {
                return None;
            }
            let lower: Vec<String> = texts.iter().map(|t| t.to_lowercase()).collect();
            if !phrases
                .iter()
                .all(|p| lower.iter().any(|t| t.contains(p.as_str())))
                || not_phrases
                    .iter()
                    .any(|p| lower.iter().any(|t| t.contains(p.as_str())))
            {
                return None;
            }
            // The score: each indexed string with its path's weight.
            let mut s = lock(&scorer);
            let mut acc = HashMap::new();
            for (path, w) in &weights {
                let mut out = Vec::new();
                strings_at(d, path, &mut out);
                for t in out {
                    s.add(t, *w, &mut acc);
                }
            }
            if let Some(w) = all {
                let mut out = Vec::new();
                every_string(d, true, &mut out);
                let named: Vec<&str> = weights
                    .iter()
                    .flat_map(|(p, _)| {
                        let mut v = Vec::new();
                        strings_at(d, p, &mut v);
                        v
                    })
                    .collect();
                for t in out {
                    if !named.iter().any(|x| std::ptr::eq(*x, t)) {
                        s.add(t, w, &mut acc);
                    }
                }
            }
            Some(s.total(&acc))
        });
        Ok(TextFound { keys, check })
    }

    fn search_stage(
        &self,
        tenant: u64,
        object: u32,
        db: &str,
        coll: &str,
        ix: &sprig_doc::docstore::text::FtsIndexMeta,
        spec: &Document,
        meta: bool,
    ) -> std::result::Result<sprig_doc::docstore::text::SearchFound, MongoError> {
        Self::stage(tenant, object, db, coll, ix, spec, meta)
    }

    fn retain(&self, tenant: u64, object: u32, keep: &[TextSpec]) {
        let Some(m) = super::manager() else {
            return;
        };
        let keep: Vec<(String, DocText)> = keep
            .iter()
            .filter_map(|s| {
                let text = match &s.definition {
                    // An Atlas search index: its fields from the definition.
                    Some(d) => {
                        let def =
                            sprig_search::def::IndexDef::from_atlas(&s.name, "", "", &to_json(d))
                                .ok()?;
                        Self::fts_text(&def, s.slot)
                    }
                    None => DocText {
                        paths: s.paths.clone(),
                        all: s.all,
                        language: s.language.clone(),
                        slot: s.slot,
                    },
                };
                Some((s.name.clone(), text))
            })
            .collect();
        retain(m, tenant, object, &keep);
    }
}

// ---------------------------------------------------------------------------
// Atlas search indexes (`$search`, `$searchMeta`, SE1065).

/// A document's values by path, for checks and facets.
struct BsonDoc<'a>(&'a Document);

fn leaves(v: &Bson, rest: Option<&str>, out: &mut Vec<sprig_search::schema::Val>) {
    use sprig_search::schema::Val;
    match (v, rest) {
        (Bson::Array(a), _) => a.iter().for_each(|x| leaves(x, rest, out)),
        (Bson::Document(d), Some(r)) => {
            let (h, t) = match r.split_once('.') {
                Some((h, t)) => (h, Some(t)),
                None => (r, None),
            };
            if let Some(x) = d.get(h) {
                leaves(x, t, out);
            }
        }
        (Bson::String(s), None) => out.push(Val::Str(s.clone())),
        (Bson::Int32(i), None) => out.push(Val::Int(i64::from(*i))),
        (Bson::Int64(i), None) => out.push(Val::Int(*i)),
        (Bson::Double(f), None) => out.push(Val::Float(*f)),
        (Bson::Boolean(b), None) => out.push(Val::Bool(*b)),
        (Bson::DateTime(t), None) => out.push(Val::Int(t.timestamp_millis())),
        (Bson::Decimal128(d), None) => {
            if let Ok(f) = d.to_string().parse::<f64>() {
                out.push(Val::Float(f));
            }
        }
        (Bson::ObjectId(o), None) => out.push(Val::Str(o.to_hex())),
        (Bson::Null, None) => out.push(Val::Null),
        _ => {}
    }
}

impl sprig_search::eval::DocValues for BsonDoc<'_> {
    fn values(&self, f: &sprig_search::def::FieldDef) -> Vec<sprig_search::schema::Val> {
        let path = if f.source_ref.is_empty() {
            &f.name
        } else {
            &f.source_ref
        };
        let mut out = Vec::new();
        leaves(&Bson::Document(self.0.clone()), Some(path), &mut out);
        out
    }
}

fn to_json(d: &Document) -> serde_json::Value {
    Bson::Document(d.clone()).into_relaxed_extjson()
}

fn syntax(e: &sprig_common::SprigError) -> MongoError {
    mongo_err(e)
}

/// `$searchMeta`'s operator and facets (`facet: {operator, facets}` or a
/// plain operator; none: every document).
fn meta_query(
    spec: &Document,
) -> std::result::Result<(sprig_search::query::SearchQuery, Option<Document>), MongoError> {
    use sprig_search::query::{SearchQuery, parse_atlas};
    let (op, facets) = if let Ok(f) = spec.get_document("facet") {
        (
            f.get_document("operator").ok().map(to_json),
            f.get_document("facets").ok().cloned(),
        )
    } else {
        let rest: Document = spec
            .iter()
            .filter(|(k, _)| !matches!(k.as_str(), "index" | "count" | "consistency"))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        ((!rest.is_empty()).then(|| to_json(&rest)), None)
    };
    let q = match op {
        Some(o) if o.as_object().is_some_and(|m| m.len() == 1) => {
            parse_atlas(&o).map_err(|e| syntax(&e))?
        }
        _ => SearchQuery::All,
    };
    Ok((q, facets))
}

/// Waits until `fx` is built and covers the unit's commits up to now.
fn ready(m: &Manager, fx: &FtIndex) -> Result<()> {
    let wait = || -> Result<()> {
        if fx.handle.phase() == Phase::Building {
            fx.handle.wait_built(super::BUILD_WAIT)?;
        }
        fx.ready(m.dispatcher())
    };
    let on_runtime = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_runtime {
        tokio::task::block_in_place(wait)
    } else {
        wait()
    }
}

impl DocTexts {
    /// What an Atlas search index's apply-time index reads: its text
    /// fields' paths, or every string (`dynamic`); words without stemming
    /// or stop words (`lucene.standard`).
    fn fts_text(def: &sprig_search::def::IndexDef, slot: u32) -> DocText {
        DocText {
            paths: def
                .fields
                .iter()
                .filter(|f| f.kind.is_text())
                .map(|f| f.source_ref.clone())
                .collect(),
            all: def.dynamic,
            language: "none".to_owned(),
            slot,
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn stage(
        tenant: u64,
        object: u32,
        db: &str,
        coll: &str,
        ix: &sprig_doc::docstore::text::FtsIndexMeta,
        spec: &Document,
        meta: bool,
    ) -> std::result::Result<sprig_doc::docstore::text::SearchFound, MongoError> {
        use sprig_search::eval;
        use sprig_search::innodb as inn;
        let def =
            sprig_search::def::IndexDef::from_atlas(&ix.name, db, coll, &to_json(&ix.definition))
                .map_err(|e| syntax(&e))?;
        let text = Self::fts_text(&def, ix.slot);
        let m = super::manager().ok_or_else(|| {
            MongoError::new(
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                "the node's full-text indexes didn't start",
            )
        })?;
        let fx = index(m, tenant, object, &ix.name, &text).map_err(|e| mongo_err(&e))?;
        ready(m, &fx).map_err(|e| mongo_err(&e))?;
        let (q, facets) = if meta {
            meta_query(spec)?
        } else {
            (
                sprig_search::query::parse_atlas(&to_json(spec)).map_err(|e| syntax(&e))?,
                None,
            )
        };
        let in_index = |f: &sprig_search::def::FieldDef| {
            f.kind.is_text() && (text.all || text.paths.contains(&f.source_ref))
        };
        let c = eval::compile(&q, &def, &fx.kind.an, &in_index).map_err(|e| syntax(&e))?;
        let snap = fx.kind.store.snapshot();
        let cands = c.candidates(&snap).unwrap_or_else(|| snap.live_docs());
        let keys: Vec<(inn::DocId, Vec<u8>)> = cands
            .iter()
            .zip(snap.hits_of(&cands))
            .filter_map(|(d, h)| h.map(|h| (*d, h.key)))
            .collect();
        // A collection whose row-level security binds the session: only
        // the documents it may see are hits, counted and faceted (SE1772;
        // the index holds every document). The command runs under the
        // session's guard (`sprig_doc::docstore::guard`).
        let policies = sprig_doc::docstore::guard::current().and_then(|g| g.of(object).cloned());
        let need_docs = !c.exact() || facets.is_some() || policies.is_some();
        let mut docs: HashMap<inn::DocId, Document> = HashMap::new();
        let mut matched: Vec<(inn::DocId, Vec<u8>)> = Vec::with_capacity(keys.len());
        if need_docs {
            let mut tx = crate::engine::store::Tx::begin(
                &fx.kind.eng,
                sprig_engine::txn::TxnOptions::default(),
            )
            .map_err(|e| mongo_err(&e))?;
            for (d, k) in keys {
                let mut full = fx.def.prefix();
                full.extend_from_slice(&k);
                let Some(raw) = tx.get(&full).map_err(|e| mongo_err(&e))? else {
                    continue;
                };
                let Ok(doc) =
                    Document::from_reader(&mut sprig_doc::docstore::layout::doc_bson(&raw))
                else {
                    continue;
                };
                let seen = policies.as_ref().is_none_or(|p| p.select.passes(&doc));
                if seen && (c.exact() || c.check(&BsonDoc(&doc), &fx.kind.an)) {
                    docs.insert(d, doc);
                    matched.push((d, k));
                }
            }
        } else {
            matched = keys;
        }
        if meta {
            // `count: {type: "total"}` asks for the exact count under
            // `total`; the default (`lowerBound`) names it so (SE1790).
            let key = match spec
                .get_document("count")
                .ok()
                .and_then(|c| c.get_str("type").ok())
            {
                Some("total") => "total",
                _ => "lowerBound",
            };
            let n = i64::try_from(matched.len()).unwrap_or(i64::MAX);
            let mut count = Document::new();
            count.insert(key, n);
            let mut out = doc! {"count": count};
            if let Some(f) = facets {
                let mut fd = Document::new();
                for (name, spec) in &f {
                    let Bson::Document(spec) = spec else { continue };
                    let path = spec.get_str("path").unwrap_or_default();
                    let n = spec
                        .get_i32("numBuckets")
                        .ok()
                        .and_then(|n| usize::try_from(n).ok())
                        .unwrap_or(10);
                    let bounds: Option<Vec<f64>> = spec.get_array("boundaries").ok().map(|a| {
                        a.iter()
                            .filter_map(|x| match x {
                                Bson::Double(f) => Some(*f),
                                Bson::Int32(i) => Some(f64::from(*i)),
                                #[allow(clippy::cast_precision_loss)]
                                Bson::Int64(i) => Some(*i as f64),
                                _ => None,
                            })
                            .collect()
                    });
                    let field = def
                        .fields
                        .iter()
                        .find(|x| x.name == path && x.facet)
                        .cloned()
                        .ok_or_else(|| {
                            MongoError::new(
                                code::BAD_VALUE,
                                format!("'{path}' is not a facet field of index '{}'", ix.name),
                            )
                        })?;
                    let vals: Vec<Vec<sprig_search::schema::Val>> = matched
                        .iter()
                        .filter_map(|(d, _)| docs.get(d))
                        .map(|doc| sprig_search::eval::DocValues::values(&BsonDoc(doc), &field))
                        .collect();
                    let b =
                        eval::facet(&field, n, bounds.as_deref(), vals.iter().map(Vec::as_slice))
                            .map_err(|e| syntax(&e))?;
                    let buckets: Vec<Bson> = b
                        .into_iter()
                        .map(|x| {
                            Bson::Document(doc! {
                                "_id": Bson::try_from(x.value).unwrap_or(Bson::Null),
                                "count": i64::try_from(x.count).unwrap_or(i64::MAX),
                            })
                        })
                        .collect();
                    fd.insert(name.clone(), doc! {"buckets": buckets});
                }
                out.insert("facet", fd);
            }
            return Ok(sprig_doc::docstore::text::SearchFound {
                hits: Vec::new(),
                meta: Some(out),
            });
        }
        let scores: HashMap<inn::DocId, f32> = match c.rank_node() {
            Some(node) => inn::rank(&node, &snap).into_iter().collect(),
            None => HashMap::new(),
        };
        let mut hits: Vec<(Vec<u8>, f64)> = matched
            .into_iter()
            .map(|(d, k)| {
                let s = if c.rank_node().is_some() {
                    f64::from(scores.get(&d).copied().unwrap_or(0.0))
                } else {
                    1.0
                };
                (k, s)
            })
            .collect();
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(sprig_doc::docstore::text::SearchFound { hits, meta: None })
    }
}
