//! MongoDB `text` indexes and `$text` on the store's collections (P1-15,
//! SE1063–SE1064).
//!
//! ```text
//! createIndexes {key: {f: "text", ...}, weights, default_language, ...}
//!   one per collection, kept in the collection's record (CollMeta::text);
//!   the node's apply-time full-text index follows it (TextHost::retain)
//! find / count / aggregate's first $match with {$text: {$search, ...}}
//!   keys    := the host's index: documents holding a word of $search
//!   docs    := those documents in the read's own snapshot, through the
//!              rest of the filter and the session's row guard
//!   matches := MongoDB's $text rules on each document (TextHost: a word,
//!              every phrase, no negated word or phrase); its textScore
//!   sort / skip / limit / projection as the read asks ({$meta: "textScore"})
//! ```
//!
//! The store doesn't analyze words (stemming, stop words): the host does,
//! for the index and for each document's check and score, so a document's
//! score comes from itself alone, as MongoDB's does.

use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::Arc;

use bson::{Bson, Document, doc};
use sprig_proto_mongo::errors::{MongoError, code};

use super::read::{Access, Plan, Scan};
use super::{Coll, DocStore, DocTxn, Name};
use crate::engine::models::SCORE_FIELD;

/// A text index's definition.
#[derive(Debug, Clone, PartialEq)]
pub struct TextIndexMeta {
    /// Its name.
    pub name: String,
    /// `listIndexes`' document.
    pub spec: Document,
    /// Fields and weights (`$**` left out: see `all`).
    pub weights: Vec<(String, f64)>,
    /// `$**`: every string, with this weight.
    pub all: Option<f64>,
    /// `default_language`.
    pub language: String,
    /// `language_override`.
    pub language_override: String,
    /// A number never reused in the collection: a new definition is a new
    /// index on the node.
    pub slot: u32,
}

/// What the host's index of a text index reads.
#[derive(Debug, Clone, PartialEq)]
pub struct TextSpec {
    /// The index's name.
    pub name: String,
    /// Paths of the strings indexed.
    pub paths: Vec<String>,
    /// Every string.
    pub all: bool,
    /// The language.
    pub language: String,
    /// Its slot.
    pub slot: u32,
    /// An Atlas search index's definition (`None`: a text index).
    pub definition: Option<Document>,
}

/// An Atlas search index (`createSearchIndexes`, `type: "search"`).
#[derive(Debug, Clone, PartialEq)]
pub struct FtsIndexMeta {
    /// Atlas's index id (an ObjectId's hex).
    pub id: String,
    /// The name.
    pub name: String,
    /// The definition as sent.
    pub definition: Document,
    /// Its slot (a new one at every definition).
    pub slot: u32,
}

impl FtsIndexMeta {
    /// Whether `which` (name, id) names it.
    #[must_use]
    pub fn is(&self, which: (Option<&str>, Option<&str>)) -> bool {
        (which.0.is_some() || which.1.is_some())
            && which.0.is_none_or(|n| n == self.name)
            && which.1.is_none_or(|d| d == self.id)
    }

    /// What the host's index reads.
    #[must_use]
    pub fn spec_for_host(&self) -> TextSpec {
        TextSpec {
            name: self.name.clone(),
            paths: Vec::new(),
            all: false,
            language: "none".to_owned(),
            slot: self.slot,
            definition: Some(self.definition.clone()),
        }
    }

    /// The record kept in the collection's record.
    #[must_use]
    pub fn to_record(&self) -> Document {
        doc! {"id": &self.id, "name": &self.name, "definition": self.definition.clone(), "slot": i64::from(self.slot)}
    }

    /// From the collection's record.
    ///
    /// # Errors
    /// The record is damaged.
    pub fn from_record(r: &Document) -> Result<Self, MongoError> {
        let damaged = || MongoError::new(code::INTERNAL_ERROR, "damaged search index record");
        Ok(Self {
            id: r.get_str("id").map_err(|_| damaged())?.to_owned(),
            name: r.get_str("name").map_err(|_| damaged())?.to_owned(),
            definition: r.get_document("definition").map_err(|_| damaged())?.clone(),
            slot: u32::try_from(r.get_i64("slot").map_err(|_| damaged())?)
                .map_err(|_| damaged())?,
        })
    }
}

/// The host's answer to a `$search` or `$searchMeta` stage.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SearchFound {
    /// Keys (`keyenc(_id)`) and scores, best first (`$search`).
    pub hits: Vec<(Vec<u8>, f64)>,
    /// `$searchMeta`'s document.
    pub meta: Option<Document>,
}

/// A `$text` query as the host takes it.
#[derive(Debug, Clone, PartialEq)]
pub struct TextQuery {
    /// `$search`.
    pub search: String,
    /// `$language` (`None`: the index's).
    pub language: Option<String>,
    /// `$caseSensitive`.
    pub case_sensitive: bool,
    /// `$diacriticSensitive`.
    pub diacritic_sensitive: bool,
}

/// A document's check and score: `None` when `$text` doesn't match it.
pub type TextCheck = Arc<dyn Fn(&Document) -> Option<f64> + Send + Sync>;

/// The host's answer to a `$text` query.
pub struct TextFound {
    /// Keys (`keyenc(_id)`) of every document that can match, from the
    /// index at least as fresh as the unit's latest commit.
    pub keys: Vec<Vec<u8>>,
    /// Each read document's check and score.
    pub check: TextCheck,
}

impl Debug for TextFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TextFound")
            .field("keys", &self.keys.len())
            .finish_non_exhaustive()
    }
}

/// The node's full-text indexes of collections (the gateway's).
pub trait TextHost: Send + Sync + Debug {
    /// The documents of collection `object` that can match `q` on its text
    /// index `ix`, and the check of each.
    ///
    /// # Errors
    /// 17262-style errors for a bad `$search`, 39826 when the index isn't
    /// ready in time (retryable), the store's.
    fn search(
        &self,
        tenant: u64,
        object: u32,
        ix: &TextIndexMeta,
        q: &TextQuery,
    ) -> Result<TextFound, MongoError>;

    /// Collection `object` now has exactly the text indexes `keep` (empty:
    /// none, or the collection went).
    fn retain(&self, tenant: u64, object: u32, keep: &[TextSpec]);

    /// A `$search` (`meta`: `$searchMeta`) stage `spec` over Atlas search
    /// index `ix` of collection `db.coll` (object `object`).
    ///
    /// # Errors
    /// The stage's syntax errors; the host's.
    #[allow(clippy::too_many_arguments)]
    fn search_stage(
        &self,
        tenant: u64,
        object: u32,
        db: &str,
        coll: &str,
        ix: &FtsIndexMeta,
        spec: &Document,
        meta: bool,
    ) -> Result<SearchFound, MongoError>;
}

fn bad(msg: impl Into<String>) -> MongoError {
    MongoError::new(code::BAD_VALUE, msg)
}

impl TextIndexMeta {
    /// What the host's index reads.
    #[must_use]
    pub fn spec_for_host(&self) -> TextSpec {
        TextSpec {
            name: self.name.clone(),
            paths: self.weights.iter().map(|(p, _)| p.clone()).collect(),
            all: self.all.is_some(),
            language: self.language.clone(),
            slot: self.slot,
            definition: None,
        }
    }

    /// Whether index specification `spec` asks for a text index (a key
    /// with a `"text"` value).
    #[must_use]
    pub fn is_text(spec: &Document) -> bool {
        spec.get_document("key")
            .is_ok_and(|k| k.values().any(|v| v.as_str() == Some("text")))
    }

    /// Parses a `createIndexes` specification with `"text"` keys.
    ///
    /// # Errors
    /// 67 for a compound key with non-text fields or bad options; 17262
    /// for an unknown language.
    #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
    pub fn parse(spec: &Document, slot: u32) -> Result<Self, MongoError> {
        let key = spec
            .get_document("key")
            .map_err(|_| bad("index specification needs a 'key'"))?;
        let mut weights: Vec<(String, f64)> = Vec::new();
        let mut all = None;
        for (k, v) in key {
            if v.as_str() != Some("text") {
                return Err(MongoError::new(
                    code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                    "compound text indexes (text keys with other keys) aren't supported on collections stored on the SprigDB engine yet",
                ));
            }
            if k == "$**" {
                all = Some(1.0);
            } else {
                weights.push((k.clone(), 1.0));
            }
        }
        if let Ok(w) = spec.get_document("weights") {
            for (k, v) in w {
                let n = match v {
                    Bson::Double(f) => Some(*f),
                    other => crate::filter::as_i64(other).map(|i| i as f64),
                }
                .filter(|n| *n > 0.0 && *n < 100_000.0)
                    .ok_or_else(|| {
                        MongoError::new(
                            code::CANNOT_CREATE_INDEX,
                            format!("text index weight must be in the exclusive interval (0,99999] but found: {v}"),
                        )
                    })?;
                if k == "$**" {
                    all = Some(n);
                } else if let Some(e) = weights.iter_mut().find(|(p, _)| p == k) {
                    e.1 = n;
                } else {
                    weights.push((k.clone(), n));
                }
            }
        }
        let language = spec
            .get_str("default_language")
            .unwrap_or("english")
            .to_owned();
        let language_override = spec
            .get_str("language_override")
            .unwrap_or("language")
            .to_owned();
        let name = match spec.get_str("name") {
            Ok(n) => n.to_owned(),
            Err(_) => key
                .keys()
                .map(|k| format!("{k}_text"))
                .collect::<Vec<_>>()
                .join("_"),
        };
        let mut wd = Document::new();
        if let Some(w) = all {
            wd.insert("$**", w);
        }
        let mut sorted = weights.clone();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        for (k, w) in &sorted {
            if w.fract() == 0.0 {
                wd.insert(k.clone(), *w as i32);
            } else {
                wd.insert(k.clone(), *w);
            }
        }
        let shown = doc! {
            "v": 2,
            "key": {"_fts": "text", "_ftsx": 1},
            "name": &name,
            "weights": wd,
            "default_language": &language,
            "language_override": &language_override,
            "textIndexVersion": 3,
        };
        Ok(Self {
            name,
            spec: shown,
            weights,
            all,
            language,
            language_override,
            slot,
        })
    }

    /// The record kept in the collection's record.
    #[must_use]
    pub fn to_record(&self) -> Document {
        doc! {
            "spec": self.spec.clone(),
            "weights": self.weights.iter().map(|(p, w)| Bson::Document(doc! {"p": p, "w": *w})).collect::<Vec<_>>(),
            "all": self.all.map_or(Bson::Null, Bson::Double),
            "slot": i64::from(self.slot),
        }
    }

    /// From the collection's record.
    ///
    /// # Errors
    /// The record is damaged.
    pub fn from_record(r: &Document) -> Result<Self, MongoError> {
        let damaged = || MongoError::new(code::INTERNAL_ERROR, "damaged text index record");
        let spec = r.get_document("spec").map_err(|_| damaged())?.clone();
        let mut weights = Vec::new();
        for w in r.get_array("weights").map_err(|_| damaged())? {
            let d = w.as_document().ok_or_else(damaged)?;
            weights.push((
                d.get_str("p").map_err(|_| damaged())?.to_owned(),
                d.get_f64("w").map_err(|_| damaged())?,
            ));
        }
        Ok(Self {
            name: spec.get_str("name").map_err(|_| damaged())?.to_owned(),
            language: spec
                .get_str("default_language")
                .unwrap_or("english")
                .to_owned(),
            language_override: spec
                .get_str("language_override")
                .unwrap_or("language")
                .to_owned(),
            all: r.get_f64("all").ok(),
            slot: u32::try_from(r.get_i64("slot").map_err(|_| damaged())?)
                .map_err(|_| damaged())?,
            weights,
            spec,
        })
    }
}

/// `$text`'s argument as the host takes it.
///
/// # Errors
/// 2 for a malformed argument.
pub fn text_query(t: &Document) -> Result<TextQuery, MongoError> {
    let mut q = TextQuery {
        search: String::new(),
        language: None,
        case_sensitive: false,
        diacritic_sensitive: false,
    };
    let mut have = false;
    for (k, v) in t {
        match (k.as_str(), v) {
            ("$search", Bson::String(s)) => {
                q.search.clone_from(s);
                have = true;
            }
            ("$search", _) => return Err(bad("$search requires a string value")),
            ("$language", Bson::String(s)) => q.language = Some(s.clone()),
            ("$language", _) => return Err(bad("$language requires a string value")),
            ("$caseSensitive", Bson::Boolean(b)) => q.case_sensitive = *b,
            ("$caseSensitive", _) => return Err(bad("$caseSensitive requires a boolean value")),
            ("$diacriticSensitive", Bson::Boolean(b)) => q.diacritic_sensitive = *b,
            ("$diacriticSensitive", _) => {
                return Err(bad("$diacriticSensitive requires a boolean value"));
            }
            (other, _) => {
                return Err(bad(format!("unknown operator: {other}")));
            }
        }
    }
    if !have {
        return Err(bad("$search required"));
    }
    Ok(q)
}

impl DocStore {
    /// Installs the node's full-text indexes (once; later calls are
    /// ignored).
    pub fn set_text_host(&self, h: Arc<dyn TextHost>) {
        let _ = self.texts.set(h);
    }

    /// Tells the host the text index collection `object` has now.
    pub(super) fn text_index_changed(
        &self,
        tenant: u64,
        object: u32,
        meta: Option<&super::catalog::CollMeta>,
    ) {
        if let Some(h) = self.texts.get() {
            let keep: Vec<TextSpec> = meta
                .map(|m| {
                    m.text
                        .iter()
                        .map(TextIndexMeta::spec_for_host)
                        .chain(m.fts.iter().map(FtsIndexMeta::spec_for_host))
                        .collect()
                })
                .unwrap_or_default();
            h.retain(tenant, object, &keep);
        }
    }

    /// Creates text index `spec` on collection `name` (made when missing):
    /// `(indexes before, after, collection created)`.
    ///
    /// # Errors
    /// 85 for another text index; 67 for a bad specification; 39662
    /// without a host (a node without full-text indexes).
    pub(super) async fn create_text_index(
        &self,
        tenant: u64,
        name: &Name,
        spec: &Document,
    ) -> Result<(usize, usize, bool), MongoError> {
        if self.texts.get().is_none() {
            return Err(MongoError::new(
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                "text indexes need the node's full-text indexes, which aren't running here",
            ));
        }
        let _g = self.ddl_guard(tenant).await;
        let (c, created) = match self.coll(tenant, name)? {
            Some(c) => (c, false),
            None => match self.create_locked(tenant, name, Document::new()).await? {
                Some(c) => (c, true),
                None => (
                    self.coll(tenant, name)?.ok_or_else(|| {
                        MongoError::new(code::INTERNAL_ERROR, "collection vanished")
                    })?,
                    false,
                ),
            },
        };
        if c.meta.view().is_some() {
            return Err(MongoError::new(
                166,
                format!("Namespace {name} is a view, not a collection"),
            ));
        }
        self.index_files_allowed(tenant, &c)?;
        let before = c.meta.index_specs().len();
        let mut meta = c.meta.clone();
        let ix = TextIndexMeta::parse(spec, meta.next_text)?;
        if let Some(ex) = &meta.text {
            if ex.spec == ix.spec {
                return Ok((before, before, created));
            }
            return Err(MongoError::new(
                code::INDEX_OPTIONS_CONFLICT,
                format!(
                    "An equivalent index already exists with a different name and options. Requested index: {}, existing index: {}",
                    ix.spec, ex.spec
                ),
            ));
        }
        if meta.indexes.iter().any(|i| i.name == ix.name) {
            return Err(MongoError::new(
                code::INDEX_KEY_SPECS_CONFLICT,
                format!(
                    "An existing index has the same name as the requested index. Requested index: {}",
                    ix.spec
                ),
            ));
        }
        meta.next_text = meta.next_text.saturating_add(1);
        meta.text = Some(ix);
        let c = self.replace_meta(tenant, meta).await?;
        self.text_index_changed(tenant, c.space.object, Some(&c.meta));
        Ok((before, before + 1, created))
    }

    /// The documents of `c` that `$text` argument `text` and the rest of
    /// the filter `rest` match, each with its `textScore` in
    /// [`SCORE_FIELD`], read in `t`.
    ///
    /// # Errors
    /// 27 without a text index; the host's and the store's.
    pub(super) fn text_docs(
        &self,
        t: &mut DocTxn,
        tenant: u64,
        c: &Coll,
        text: &Document,
        rest: &Document,
    ) -> Result<Vec<Document>, MongoError> {
        let q = text_query(text)?;
        let Some(ix) = &c.meta.text else {
            return Err(MongoError::new(
                code::INDEX_NOT_FOUND,
                "text index required for $text query",
            ));
        };
        let host = self.texts.get().ok_or_else(|| {
            MongoError::new(
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                "$text needs the node's full-text indexes, which aren't running here",
            )
        })?;
        let pred = crate::filter::parse(rest)?;
        let found = host.search(tenant, c.space.object, ix, &q)?;
        let cx = crate::agg::AggExpr { now: self.now() };
        let mut out = Vec::new();
        for chunk in found.keys.chunks(500) {
            let plan = Plan {
                access: Access::Ids(chunk.iter().cloned().collect::<VecDeque<_>>()),
                sorted: false,
                index: None,
                bounded: true,
            };
            Scan::new(&plan).run(t, c, &pred, &cx, |_, mut d| {
                if let Some(s) = (found.check)(&d) {
                    d.insert(SCORE_FIELD, Bson::Double(s));
                    out.push(d);
                }
                true
            })?;
        }
        Ok(out)
    }
}

impl DocStore {
    /// `createSearchIndexes` with `type: "search"` (each `(name,
    /// definition)`): the created (or already present) indexes' `{id,
    /// name}`.
    ///
    /// # Errors
    /// 26 for a missing collection; 68 for a name taken by another
    /// definition; 39662 without a host.
    pub(super) async fn create_fts_indexes(
        &self,
        tenant: u64,
        name: &Name,
        wanted: Vec<(String, Document)>,
    ) -> Result<Vec<Document>, MongoError> {
        if self.texts.get().is_none() {
            return Err(MongoError::new(
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                "search indexes need the node's full-text indexes, which aren't running here",
            ));
        }
        let _g = self.ddl_guard(tenant).await;
        let Some(c) = self.coll(tenant, name)? else {
            return Err(MongoError::new(
                code::NAMESPACE_NOT_FOUND,
                format!("Collection '{name}' does not exist."),
            ));
        };
        self.index_files_allowed(tenant, &c)?;
        let mut meta = c.meta.clone();
        let mut out = Vec::new();
        for (n, def) in wanted {
            if let Some(ex) = meta.fts.iter().find(|i| i.name == n) {
                if ex.definition == def {
                    out.push(doc! {"id": &ex.id, "name": &ex.name});
                    continue;
                }
                return Err(MongoError::new(
                    code::INDEX_ALREADY_EXISTS,
                    format!(
                        "Duplicate Index: search index '{n}' already exists with another definition"
                    ),
                ));
            }
            if meta.search_indexes.iter().any(|i| i.name == n) {
                return Err(MongoError::new(
                    code::INDEX_ALREADY_EXISTS,
                    format!("Duplicate Index: search index '{n}' already exists"),
                ));
            }
            let ix = FtsIndexMeta {
                id: bson::oid::ObjectId::new().to_hex(),
                name: n,
                definition: def,
                slot: meta.next_text,
            };
            meta.next_text = meta.next_text.saturating_add(1);
            out.push(doc! {"id": &ix.id, "name": &ix.name});
            meta.fts.push(ix);
        }
        let c = self.replace_meta(tenant, meta).await?;
        self.text_index_changed(tenant, c.space.object, Some(&c.meta));
        Ok(out)
    }

    /// `updateSearchIndex` / `dropSearchIndex` on an Atlas search index:
    /// `false` when `which` names none.
    ///
    /// # Errors
    /// The store's.
    pub(super) async fn change_fts_index(
        &self,
        tenant: u64,
        name: &Name,
        which: (Option<&str>, Option<&str>),
        new_def: Option<&Document>,
    ) -> Result<bool, MongoError> {
        let _g = self.ddl_guard(tenant).await;
        let Some(c) = self.coll(tenant, name)? else {
            return Ok(false);
        };
        let mut meta = c.meta.clone();
        let Some(i) = meta.fts.iter().position(|x| x.is(which)) else {
            return Ok(false);
        };
        match new_def {
            None => {
                meta.fts.remove(i);
            }
            Some(d) => {
                if meta.fts[i].definition == *d {
                    return Ok(true);
                }
                meta.fts[i].definition = d.clone();
                meta.fts[i].slot = meta.next_text;
                meta.next_text = meta.next_text.saturating_add(1);
            }
        }
        let c = self.replace_meta(tenant, meta).await?;
        self.text_index_changed(tenant, c.space.object, Some(&c.meta));
        Ok(true)
    }

    /// `$listSearchIndexes` rows of the Atlas search indexes of `c`.
    pub(super) fn list_fts(c: &Coll, by_name: Option<&str>, by_id: Option<&str>) -> Vec<Document> {
        c.meta
            .fts
            .iter()
            .filter(|ix| by_name.is_none_or(|n| n == ix.name) && by_id.is_none_or(|i| i == ix.id))
            .map(|ix| {
                doc! {
                    "id": &ix.id,
                    "name": &ix.name,
                    "type": "search",
                    "status": "READY",
                    "queryable": true,
                    "latestDefinition": ix.definition.clone(),
                }
            })
            .collect()
    }

    /// A first-stage `$search` (`meta`: `$searchMeta`) over collection `c`
    /// (`None`: missing): the documents in score order, each with its
    /// score, read in `t`; or `$searchMeta`'s one document.
    ///
    /// # Errors
    /// The stage's; the host's.
    pub(super) fn fts_stage(
        &self,
        t: &mut DocTxn,
        tenant: u64,
        c: Option<&Coll>,
        arg: &Bson,
        meta: bool,
    ) -> Result<Vec<Document>, MongoError> {
        let name = if meta { "$searchMeta" } else { "$search" };
        let Bson::Document(spec) = arg else {
            return Err(MongoError::new(
                code::FAILED_TO_PARSE,
                format!("{name} must take a nested object"),
            ));
        };
        let Some(c) = c else {
            return Ok(Vec::new());
        };
        let want = spec.get_str("index").unwrap_or("default");
        // As in Atlas, an index that doesn't exist finds nothing.
        let Some(ix) = c.meta.fts.iter().find(|i| i.name == want) else {
            return Ok(Vec::new());
        };
        let host = self.texts.get().ok_or_else(|| {
            MongoError::new(
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
                format!("{name} needs the node's full-text indexes, which aren't running here"),
            )
        })?;
        let found = host.search_stage(
            tenant,
            c.space.object,
            &c.meta.db,
            &c.meta.name,
            ix,
            spec,
            meta,
        )?;
        if meta {
            return Ok(found.meta.into_iter().collect());
        }
        let scores: std::collections::HashMap<Vec<u8>, f64> = found.hits.iter().cloned().collect();
        let mut docs: std::collections::HashMap<Vec<u8>, Document> =
            std::collections::HashMap::new();
        let cx = crate::agg::AggExpr { now: self.now() };
        let pred = crate::filter::parse(&Document::new())?;
        for chunk in found.hits.chunks(500) {
            let plan = Plan {
                access: Access::Ids(chunk.iter().map(|h| h.0.clone()).collect::<VecDeque<_>>()),
                sorted: false,
                index: None,
                bounded: true,
            };
            Scan::new(&plan).run(t, c, &pred, &cx, |k, mut d| {
                if let Some(s) = scores.get(&k) {
                    d.insert(SCORE_FIELD, Bson::Double(*s));
                    docs.insert(k, d);
                }
                true
            })?;
        }
        Ok(found
            .hits
            .iter()
            .filter_map(|(k, _)| docs.remove(k))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn specs_parse_as_mongodb_shows_them() {
        let t = TextIndexMeta::parse(
            &doc! {"key": {"title": "text", "body": "text"}, "weights": {"title": 10}},
            3,
        )
        .unwrap();
        assert_eq!(t.name, "title_text_body_text");
        assert_eq!(
            t.spec.get_document("weights").unwrap(),
            &doc! {"body": 1, "title": 10}
        );
        assert_eq!(t.spec.get_str("default_language").unwrap(), "english");
        let back = TextIndexMeta::from_record(&t.to_record()).unwrap();
        assert_eq!(back, t);
        let all = TextIndexMeta::parse(&doc! {"key": {"$**": "text"}, "name": "all"}, 1).unwrap();
        assert_eq!(all.all, Some(1.0));
        assert!(all.weights.is_empty());
        assert!(TextIndexMeta::parse(&doc! {"key": {"a": 1, "t": "text"}}, 1).is_err());
        assert!(TextIndexMeta::is_text(&doc! {"key": {"t": "text"}}));
        assert!(!TextIndexMeta::is_text(&doc! {"key": {"t": 1}}));
    }

    #[test]
    fn text_arguments() {
        let q = text_query(&doc! {"$search": "a \"b c\" -d", "$caseSensitive": true}).unwrap();
        assert!(q.case_sensitive);
        assert_eq!(q.search, "a \"b c\" -d");
        assert!(text_query(&doc! {"$language": "en"}).is_err());
        assert!(text_query(&doc! {"$search": 1}).is_err());
    }
}
