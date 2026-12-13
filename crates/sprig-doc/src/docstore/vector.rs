//! Vector search on the store's collections, as Atlas Vector Search
//! answers it: search indexes of type `vectorSearch` (kept in the
//! collection's record), the `$vectorSearch` stage and the
//! `$listSearchIndexes` stage.
//!
//! ```text
//! createSearchIndexes / updateSearchIndex / dropSearchIndex
//!   the definition (Atlas's JSON, checked) in CollMeta::search_indexes,
//!   each with a slot number never reused in the collection; the node's
//!   graphs follow the record (VectorHost::retain)
//! $vectorSearch (first stage only)
//!   exact (exact: true, a flat index, raw dotProduct, inside a
//!   transaction, or no graph ready): every document the filter and the
//!   session's row guard pass, ranked by exact distance
//!   approximate: numCandidates keys from the node's graph, the documents
//!   read back in the aggregation's own snapshot through the same filter
//!   and guard, ranked by the exact distance of their stored vectors; the
//!   candidate list grows x4 (to 10,000) while too few pass, then the
//!   search finishes exactly
//! ```
//!
//! A graph that lags its collection can cost recall, never a wrong hit or
//! a wrong score: every hit's distance comes from the document itself.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::sync::Arc;

use bson::spec::BinarySubtype;
use bson::{Binary, Bson, Document, RawBsonRef, RawDocument, doc};
use sprig_proto_mongo::errors::{MongoError, code};

use super::read::{self, Access, Plan, Scan, Want};
use super::{Coll, DocStore, DocTxn, Name};
use crate::engine::models::SCORE_FIELD;
use crate::filter;

/// The largest `numCandidates` and `limit`.
pub const MAX_CANDIDATES: usize = 10_000;
/// Vector search indexes per collection (39740 past it).
pub const MAX_INDEXES: usize = 4;
/// The largest `numDimensions`.
pub const MAX_DIMS: usize = 8192;
/// Vector fields per index (a graph's slot is `index slot x 16 + field`).
const MAX_FIELDS: usize = 16;

/// `ER_SPRIG_VECTOR_DIMENSION_MISMATCH`.
pub const DIMENSION_MISMATCH: i32 = 39_736;
/// `ER_SPRIG_VECTOR_METRIC_MISMATCH`.
pub const METRIC_MISMATCH: i32 = 39_737;
/// `ER_SPRIG_VECTOR_LIMIT_INVALID`.
pub const LIMIT_INVALID: i32 = 39_738;
/// `ER_SPRIG_VECTOR_FILTER_NOT_INDEXED`.
pub const FILTER_NOT_INDEXED: i32 = 39_739;
/// `ER_SPRIG_VECTOR_TOO_MANY_INDEXES`.
pub const TOO_MANY_INDEXES: i32 = 39_740;

fn bad(msg: impl Into<String>) -> MongoError {
    MongoError::new(code::BAD_VALUE, msg)
}

fn unsupported(msg: impl Into<String>) -> MongoError {
    MongoError::new(code::SPRIG_DOC_FEATURE_UNSUPPORTED, msg)
}

fn num(v: &Bson) -> Option<f64> {
    match v {
        Bson::Double(f) => Some(*f),
        Bson::Int32(i) => Some(f64::from(*i)),
        #[allow(clippy::cast_precision_loss)]
        Bson::Int64(i) => Some(*i as f64),
        Bson::Decimal128(d) => d.to_string().parse().ok(),
        _ => None,
    }
}

/// A whole number in `lo..=hi`.
fn whole(v: &Bson, lo: usize, hi: usize) -> Option<usize> {
    let f = num(v)?;
    #[allow(clippy::cast_precision_loss)]
    if f.fract() != 0.0 || f < lo as f64 || f > hi as f64 {
        return None;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    Some(f as usize)
}

// ---------------------------------------------------------------------------
// Index definitions.

/// How an index compares vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Similarity {
    /// `euclidean`.
    Euclidean,
    /// `cosine`.
    Cosine,
    /// `dotProduct`: cosine over the vectors (Atlas's answer for the unit
    /// vectors it asks for), or the raw inner product with
    /// `sprigDotProduct: "raw"`.
    DotProduct,
}

impl Similarity {
    /// Atlas's name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Euclidean => "euclidean",
            Self::Cosine => "cosine",
            Self::DotProduct => "dotProduct",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "euclidean" => Some(Self::Euclidean),
            "cosine" => Some(Self::Cosine),
            "dotProduct" => Some(Self::DotProduct),
            _ => None,
        }
    }
}

/// One `vector` field of an index.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorField {
    /// The field (dotted).
    pub path: String,
    /// `numDimensions`.
    pub dims: usize,
    /// `similarity`.
    pub similarity: Similarity,
    /// `indexingMethod: "flat"`: always searched exactly.
    pub flat: bool,
    /// `hnswOptions.maxEdges` (default 16).
    pub max_edges: u16,
    /// `hnswOptions.numEdgeCandidates` (default 100).
    pub edge_candidates: u16,
}

/// A checked `vectorSearch` index definition.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchDef {
    /// The `vector` fields, in definition order.
    pub vectors: Vec<VectorField>,
    /// The `filter` fields.
    pub filters: Vec<String>,
    /// `sprigDotProduct: "raw"`: `dotProduct` ranks and scores by the raw
    /// inner product.
    pub raw_dot: bool,
}

fn check_path(p: &str) -> Result<(), MongoError> {
    if p.is_empty() || p.starts_with('$') || p.split('.').any(str::is_empty) {
        return Err(bad(format!("'{p}' is not a valid field path")));
    }
    Ok(())
}

impl SearchDef {
    /// Parses and checks a `vectorSearch` index definition.
    ///
    /// # Errors
    /// 2 for a malformed definition; 39662 for parts the store doesn't
    /// serve (`nestedRoot`, `autoEmbed` fields).
    #[allow(clippy::too_many_lines)] // one check per field of the definition
    pub fn parse(def: &Document) -> Result<Self, MongoError> {
        for k in def.keys() {
            match k.as_str() {
                "fields" | "storedSource" | "sprigDotProduct" => {}
                "nestedRoot" => {
                    return Err(unsupported(
                        "nestedRoot isn't supported in vector search indexes on collections stored on the SprigDB engine yet",
                    ));
                }
                other => {
                    return Err(bad(format!(
                        "unknown field '{other}' in a vectorSearch index definition"
                    )));
                }
            }
        }
        let raw_dot = match def.get("sprigDotProduct") {
            None => false,
            Some(Bson::String(s)) if s == "raw" => true,
            Some(Bson::String(s)) if s == "cosine" => false,
            Some(_) => return Err(bad("sprigDotProduct must be \"raw\" or \"cosine\"")),
        };
        let Some(Bson::Array(fields)) = def.get("fields") else {
            return Err(bad("a vectorSearch index definition needs 'fields'"));
        };
        let mut vectors = Vec::new();
        let mut filters: Vec<String> = Vec::new();
        for f in fields {
            let Bson::Document(f) = f else {
                return Err(bad("each field definition must be an object"));
            };
            let path = f
                .get_str("path")
                .map_err(|_| bad("a field definition needs a 'path'"))?
                .to_owned();
            check_path(&path)?;
            if vectors.iter().any(|v: &VectorField| v.path == path) || filters.contains(&path) {
                return Err(bad(format!("path '{path}' is defined more than once")));
            }
            match f.get_str("type").unwrap_or("") {
                "vector" => {
                    for k in f.keys() {
                        if !matches!(
                            k.as_str(),
                            "type"
                                | "path"
                                | "numDimensions"
                                | "similarity"
                                | "quantization"
                                | "indexingMethod"
                                | "hnswOptions"
                        ) {
                            return Err(bad(format!("unknown field '{k}' in a vector field")));
                        }
                    }
                    let dims = f
                        .get("numDimensions")
                        .and_then(|v| whole(v, 1, MAX_DIMS))
                        .ok_or_else(|| {
                            bad(format!(
                                "numDimensions must be a whole number from 1 to {MAX_DIMS}"
                            ))
                        })?;
                    let similarity = Similarity::parse(f.get_str("similarity").unwrap_or(""))
                        .ok_or_else(|| {
                            bad("similarity must be one of euclidean, cosine, dotProduct")
                        })?;
                    match f.get_str("quantization").unwrap_or("none") {
                        "none" | "scalar" => {}
                        "binary" => {
                            if dims % 8 != 0 {
                                return Err(bad(
                                    "numDimensions must be a multiple of 8 for binary quantization",
                                ));
                            }
                        }
                        _ => return Err(bad("quantization must be one of none, scalar, binary")),
                    }
                    let flat = match f.get_str("indexingMethod").unwrap_or("hnsw") {
                        "hnsw" => false,
                        "flat" => true,
                        _ => return Err(bad("indexingMethod must be hnsw or flat")),
                    };
                    let (mut max_edges, mut edge_candidates) = (16u16, 100u16);
                    if let Some(h) = f.get("hnswOptions") {
                        let Bson::Document(h) = h else {
                            return Err(bad("hnswOptions must be an object"));
                        };
                        if flat {
                            return Err(bad("hnswOptions are only valid with indexingMethod hnsw"));
                        }
                        for (k, v) in h {
                            match k.as_str() {
                                "maxEdges" => {
                                    max_edges = whole(v, 16, 64)
                                        .and_then(|n| u16::try_from(n).ok())
                                        .ok_or_else(|| {
                                            bad("hnswOptions.maxEdges must be from 16 to 64")
                                        })?;
                                }
                                "numEdgeCandidates" => {
                                    edge_candidates = whole(v, 100, 3200)
                                        .and_then(|n| u16::try_from(n).ok())
                                        .ok_or_else(|| {
                                            bad("hnswOptions.numEdgeCandidates must be from 100 to 3200")
                                        })?;
                                }
                                other => {
                                    return Err(bad(format!(
                                        "unknown field '{other}' in hnswOptions"
                                    )));
                                }
                            }
                        }
                    }
                    vectors.push(VectorField {
                        path,
                        dims,
                        similarity,
                        flat,
                        max_edges,
                        edge_candidates,
                    });
                }
                "filter" => {
                    if let Some(k) = f.keys().find(|k| !matches!(k.as_str(), "type" | "path")) {
                        return Err(bad(format!("unknown field '{k}' in a filter field")));
                    }
                    filters.push(path);
                }
                "autoEmbed" | "text" => {
                    return Err(unsupported(
                        "automated embedding fields aren't supported in vector search indexes on collections stored on the SprigDB engine yet",
                    ));
                }
                other => return Err(bad(format!("unknown field type '{other}'"))),
            }
        }
        if vectors.is_empty() {
            return Err(bad(
                "a vectorSearch index needs at least one field of type vector",
            ));
        }
        if vectors.len() > MAX_FIELDS {
            return Err(bad(format!(
                "a vectorSearch index has at most {MAX_FIELDS} vector fields"
            )));
        }
        Ok(Self {
            vectors,
            filters,
            raw_dot,
        })
    }

    /// The checked form a record keeps ([`CHECKED_VERSION`]).
    #[must_use]
    pub fn to_checked(&self) -> Document {
        let vectors: Vec<Bson> = self
            .vectors
            .iter()
            .map(|v| {
                Bson::Document(doc! {
                    "path": &v.path,
                    "dims": i64::try_from(v.dims).unwrap_or(i64::MAX),
                    "similarity": v.similarity.name(),
                    "flat": v.flat,
                    "maxEdges": i32::from(v.max_edges),
                    "edgeCandidates": i32::from(v.edge_candidates),
                })
            })
            .collect();
        doc! {"v": CHECKED_VERSION, "vectors": vectors, "filters": self.filters.clone(), "rawDot": self.raw_dot}
    }

    /// A record's checked form; `None` for another version or a damaged
    /// one (the caller checks the definition again).
    #[must_use]
    pub fn from_checked(d: &Document) -> Option<Self> {
        if d.get_i32("v").ok()? != CHECKED_VERSION {
            return None;
        }
        let mut vectors = Vec::new();
        for v in d.get_array("vectors").ok()? {
            let v = v.as_document()?;
            vectors.push(VectorField {
                path: v.get_str("path").ok()?.to_owned(),
                dims: whole(v.get("dims")?, 1, MAX_DIMS)?,
                similarity: Similarity::parse(v.get_str("similarity").ok()?)?,
                flat: v.get_bool("flat").ok()?,
                max_edges: u16::try_from(v.get_i32("maxEdges").ok()?).ok()?,
                edge_candidates: u16::try_from(v.get_i32("edgeCandidates").ok()?).ok()?,
            });
        }
        let filters = d
            .get_array("filters")
            .ok()?
            .iter()
            .map(|f| f.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            vectors,
            filters,
            raw_dot: d.get_bool("rawDot").ok()?,
        })
    }

    /// A stored definition that today's checks refuse (an older build
    /// accepted it), read as far as it can be: each `vector` field with a
    /// path, a `numDimensions` in range and a known `similarity` (anything
    /// else of it at its default), each `filter` field with a path, at most
    /// [`MAX_FIELDS`] vector fields; the rest is ignored. Never fails: an
    /// index left with no vector field still lists, and searches on it
    /// answer that the path isn't indexed.
    #[must_use]
    pub fn parse_lenient(def: &Document) -> Self {
        let raw_dot = def.get_str("sprigDotProduct") == Ok("raw");
        let mut vectors: Vec<VectorField> = Vec::new();
        let mut filters: Vec<String> = Vec::new();
        for f in def
            .get_array("fields")
            .map(|a| a.iter().filter_map(Bson::as_document).collect::<Vec<_>>())
            .unwrap_or_default()
        {
            let Ok(path) = f.get_str("path") else {
                continue;
            };
            if check_path(path).is_err()
                || vectors.iter().any(|v| v.path == path)
                || filters.iter().any(|p| p == path)
            {
                continue;
            }
            match f.get_str("type") {
                Ok("vector") if vectors.len() < MAX_FIELDS => {
                    let (Some(dims), Some(similarity)) = (
                        f.get("numDimensions").and_then(|v| whole(v, 1, MAX_DIMS)),
                        Similarity::parse(f.get_str("similarity").unwrap_or("")),
                    ) else {
                        continue;
                    };
                    let h = f.get_document("hnswOptions").ok();
                    let opt = |k: &str, lo: usize, hi: usize, dflt: u16| {
                        h.and_then(|h| h.get(k))
                            .and_then(|v| whole(v, lo, hi))
                            .and_then(|n| u16::try_from(n).ok())
                            .unwrap_or(dflt)
                    };
                    vectors.push(VectorField {
                        path: path.to_owned(),
                        dims,
                        similarity,
                        flat: f.get_str("indexingMethod") == Ok("flat"),
                        max_edges: opt("maxEdges", 16, 64, 16),
                        edge_candidates: opt("numEdgeCandidates", 100, 3200, 100),
                    });
                }
                Ok("filter") => filters.push(path.to_owned()),
                _ => {}
            }
        }
        Self {
            vectors,
            filters,
            raw_dot,
        }
    }
}

/// The version of the checked definition a record keeps beside the
/// definition as sent (`checked.v`). A build that changes the checked
/// form raises it; entries of other versions are checked again.
pub const CHECKED_VERSION: i32 = 1;

/// One search index of a collection, as its record keeps it.
#[derive(Debug, Clone)]
pub struct SearchIndexMeta {
    /// Atlas's index id (an ObjectId's hex).
    pub id: String,
    /// The name.
    pub name: String,
    /// The slot (never reused in the collection, a new one at every
    /// `updateSearchIndex`): names the node's graphs of this definition.
    pub slot: u16,
    /// The definition as sent.
    pub definition: Document,
    /// The definition, checked.
    pub def: SearchDef,
}

impl SearchIndexMeta {
    /// The record's entry: the definition as sent, and its checked form
    /// ([`CHECKED_VERSION`]), which later builds read instead of checking
    /// the definition again.
    #[must_use]
    pub fn to_record(&self) -> Document {
        doc! {"id": &self.id, "name": &self.name, "slot": i32::from(self.slot), "type": "vectorSearch",
        "definition": self.definition.clone(), "checked": self.def.to_checked()}
    }

    /// From a record's entry. The checked form is read when the entry has
    /// one this build knows; otherwise (an entry written before it, or by a
    /// newer build) the definition is checked again, and one today's checks
    /// refuse is read leniently ([`SearchDef::parse_lenient`]): a stored
    /// definition never stops its collection from loading.
    ///
    /// # Errors
    /// The entry is damaged.
    pub fn from_record(d: &Document) -> Result<Self, MongoError> {
        let damaged = || MongoError::new(code::INTERNAL_ERROR, "damaged search index record");
        let definition = d.get_document("definition").map_err(|_| damaged())?.clone();
        let def = d
            .get_document("checked")
            .ok()
            .and_then(SearchDef::from_checked)
            .or_else(|| SearchDef::parse(&definition).ok())
            .unwrap_or_else(|| SearchDef::parse_lenient(&definition));
        Ok(Self {
            id: d.get_str("id").map_err(|_| damaged())?.to_owned(),
            name: d.get_str("name").map_err(|_| damaged())?.to_owned(),
            slot: u16::try_from(d.get_i32("slot").map_err(|_| damaged())?)
                .map_err(|_| damaged())?,
            def,
            definition,
        })
    }

    /// Whether this index is the one `which` (name, id) names: every one
    /// given must match (at least one is).
    #[must_use]
    pub fn is(&self, which: (Option<&str>, Option<&str>)) -> bool {
        (which.0.is_some() || which.1.is_some())
            && which.0.is_none_or(|n| n == self.name)
            && which.1.is_none_or(|d| d == self.id)
    }

    /// The graph the node keeps for vector field `i` (`None`: searched
    /// exactly, always).
    #[must_use]
    pub fn graph(&self, i: usize) -> Option<GraphSpec> {
        let v = self.def.vectors.get(i)?;
        if v.flat || (v.similarity == Similarity::DotProduct && self.def.raw_dot) {
            return None;
        }
        Some(GraphSpec {
            slot: u32::from(self.slot) * u32::try_from(MAX_FIELDS).ok()? + u32::try_from(i).ok()?,
            index: self.name.clone(),
            path: v.path.clone(),
            dims: u32::try_from(v.dims).ok()?,
            cosine: v.similarity != Similarity::Euclidean,
            max_edges: v.max_edges,
            edge_candidates: v.edge_candidates,
        })
    }

    /// Every graph of this index.
    #[must_use]
    pub fn graphs(&self) -> Vec<GraphSpec> {
        (0..self.def.vectors.len())
            .filter_map(|i| self.graph(i))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// The node's graphs.

/// A graph the node keeps for one vector field of a search index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphSpec {
    /// Unique in the collection for the life of the collection.
    pub slot: u32,
    /// The index's name (for messages).
    pub index: String,
    /// The vector field.
    pub path: String,
    /// `numDimensions`: other lengths stay out.
    pub dims: u32,
    /// Ranked by cosine (`cosine`, `dotProduct`), else euclidean.
    pub cosine: bool,
    /// `hnswOptions.maxEdges`.
    pub max_edges: u16,
    /// `hnswOptions.numEdgeCandidates`.
    pub edge_candidates: u16,
}

/// Where a graph is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphState {
    /// Being built from the collection: searches are exact meanwhile.
    Building,
    /// Serving approximate searches.
    Ready,
    /// None here (an index searched exactly, a replica that keeps no
    /// graph, a graph that failed or is over its memory budget): every
    /// search is exact. The reason, for listings.
    Exact(String),
}

/// What one collection's record says about its graphs
/// ([`DocStore::graph_catalog`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollGraphs {
    /// Every graph of its search indexes.
    pub graphs: Vec<GraphSpec>,
    /// The first graph slot not given out when the record was read: a
    /// graph at or past it belongs to a definition newer than the read.
    pub next_slot: u32,
}

/// The graphs of a tenant's collections, read fresh from their records.
#[derive(Debug, Clone, Default)]
pub struct GraphCatalog {
    /// The first collection object not given out when the records were
    /// read: a graph of an object at or past it is newer than the read.
    pub next_object: u32,
    /// By collection object.
    pub colls: std::collections::HashMap<u32, CollGraphs>,
}

impl GraphCatalog {
    /// Whether the node's graph at `slot` of collection `object` is one no
    /// index names any more (its index dropped or redefined, or its
    /// collection dropped). A graph newer than the read is never stale.
    #[must_use]
    pub fn is_stale(&self, object: u32, slot: u32) -> bool {
        if object >= self.next_object {
            return false;
        }
        match self.colls.get(&object) {
            None => true,
            Some(c) => slot < c.next_slot && !c.graphs.iter().any(|g| g.slot == slot),
        }
    }
}

/// The node's vector graphs over collections (the gateway's, over the
/// engine's apply-time indexes). Its calls never fail a query: `None` and
/// [`GraphState::Exact`] send the search down the exact path.
pub trait VectorHost: Send + Sync + std::fmt::Debug {
    /// Up to `want` document keys (`keyenc(_id)`) nearest `q` in graph `g`
    /// of collection object `object`, nearest first, at least as fresh as
    /// the unit's latest commit; `None` when no graph is ready here (the
    /// caller searches exactly; the host may start building one).
    fn candidates(
        &self,
        tenant: u64,
        object: u32,
        g: &GraphSpec,
        q: &[f32],
        want: usize,
        ef: usize,
    ) -> Option<Vec<Vec<u8>>>;

    /// Graph `g`'s state, for `$listSearchIndexes`.
    fn state(&self, tenant: u64, object: u32, g: &GraphSpec) -> GraphState;

    /// Collection object `object` now has exactly the graphs `keep`: the
    /// host builds the new ones and drops the others (`keep` empty: the
    /// collection went).
    fn retain(&self, tenant: u64, object: u32, keep: &[GraphSpec]);
}

// ---------------------------------------------------------------------------
// Stored vectors.

fn floats_of_binary(b: &Binary) -> Option<Vec<f32>> {
    if b.subtype != BinarySubtype::Vector {
        return None;
    }
    match bson::binary::Vector::try_from(b.clone()).ok()? {
        bson::binary::Vector::Float32(f) => Some(f),
        bson::binary::Vector::Int8(i) => Some(i.into_iter().map(f32::from).collect()),
        bson::binary::Vector::PackedBit(_) => None,
    }
}

/// `v` as a vector of `dims` values: an array of exactly `dims` numbers,
/// or BinData subtype 9 (`float32` or `int8`) of `dims` values, every value
/// finite as an `f32`.
fn as_vector(v: &Bson, dims: usize) -> Option<Vec<f32>> {
    let out: Vec<f32> = match v {
        Bson::Array(a) => {
            if a.len() != dims {
                return None;
            }
            #[allow(clippy::cast_possible_truncation)]
            a.iter()
                .map(|x| num(x).map(|f| f as f32))
                .collect::<Option<_>>()?
        }
        Bson::Binary(b) => floats_of_binary(b)?,
        _ => return None,
    };
    (out.len() == dims && out.iter().all(|x| x.is_finite())).then_some(out)
}

fn nonzero(v: &[f32]) -> bool {
    v.iter().any(|x| *x != 0.0)
}

/// The value at dotted `path` of `d`, through embedded documents only.
fn at_path<'a>(d: &'a Document, path: &str) -> Option<&'a Bson> {
    let mut cur = d;
    let mut parts = path.split('.').peekable();
    while let Some(p) = parts.next() {
        let v = cur.get(p)?;
        if parts.peek().is_none() {
            return Some(v);
        }
        cur = v.as_document()?;
    }
    None
}

/// The vector document `d` holds at `path` for an index of `dims`
/// dimensions (`None`: the document is not in the index). Under cosine a
/// zero vector has no direction and stays out.
#[must_use]
pub fn vector_in(d: &Document, path: &str, dims: usize, cosine: bool) -> Option<Vec<f32>> {
    let v = as_vector(at_path(d, path)?, dims)?;
    (!cosine || nonzero(&v)).then_some(v)
}

/// [`vector_in`] of a stored document (`header u8 | BSON`, the value of a
/// key under [`super::layout::Space::docs`]), reading only the path: for
/// the graph's apply-time feed.
#[must_use]
pub fn stored_vector(value: &[u8], path: &str, dims: usize, cosine: bool) -> Option<Vec<f32>> {
    let mut cur = RawDocument::from_bytes(super::layout::doc_bson(value)).ok()?;
    let mut parts = path.split('.').peekable();
    let leaf = loop {
        let p = parts.next()?;
        let v = cur.get(p).ok()??;
        if parts.peek().is_none() {
            break v;
        }
        match v {
            RawBsonRef::Document(d) => cur = d,
            _ => return None,
        }
    };
    let v: Vec<f32> = match leaf {
        RawBsonRef::Array(a) => {
            let mut out = Vec::with_capacity(dims);
            for x in a {
                #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
                let f = match x.ok()? {
                    RawBsonRef::Double(f) => f as f32,
                    RawBsonRef::Int32(i) => i as f32,
                    RawBsonRef::Int64(i) => i as f32,
                    RawBsonRef::Decimal128(d) => d.to_string().parse::<f64>().ok()? as f32,
                    _ => return None,
                };
                out.push(f);
                if out.len() > dims {
                    return None;
                }
            }
            out
        }
        RawBsonRef::Binary(b) => floats_of_binary(&Binary {
            subtype: b.subtype,
            bytes: b.bytes.to_vec(),
        })?,
        _ => return None,
    };
    (v.len() == dims && v.iter().all(|x| x.is_finite()) && (!cosine || nonzero(&v))).then_some(v)
}

// ---------------------------------------------------------------------------
// Distances and scores (f64 over the f32 values, as `sprig_vector::brute`).

/// How one search ranks and scores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rank {
    Euclidean,
    Cosine,
    /// The raw inner product (`sprigDotProduct: "raw"`).
    Dot,
}

impl Rank {
    fn of(s: Similarity, raw_dot: bool) -> Self {
        match s {
            Similarity::Euclidean => Self::Euclidean,
            Similarity::DotProduct if raw_dot => Self::Dot,
            Similarity::Cosine | Similarity::DotProduct => Self::Cosine,
        }
    }

    /// Smaller is nearer: the euclidean distance, 1 - cosine, or the
    /// negated inner product.
    fn distance(self, a: &[f32], b: &[f32]) -> f64 {
        match self {
            Self::Euclidean => a
                .iter()
                .zip(b)
                .map(|(x, y)| {
                    let d = f64::from(*x) - f64::from(*y);
                    d * d
                })
                .sum::<f64>()
                .sqrt(),
            Self::Cosine => {
                let (mut dot, mut na, mut nb) = (0.0f64, 0.0f64, 0.0f64);
                for (x, y) in a.iter().zip(b) {
                    let (x, y) = (f64::from(*x), f64::from(*y));
                    dot += x * y;
                    na += x * x;
                    nb += y * y;
                }
                if na == 0.0 || nb == 0.0 {
                    return 1.0;
                }
                1.0 - dot / (na * nb).sqrt()
            }
            Self::Dot => -a
                .iter()
                .zip(b)
                .map(|(x, y)| f64::from(*x) * f64::from(*y))
                .sum::<f64>(),
        }
    }

    /// Atlas's score: euclidean `1 / (1 + d)`; cosine `(1 + cos) / 2`; the
    /// raw inner product `(1 + dot) / 2`.
    fn score(self, d: f64) -> f64 {
        match self {
            Self::Euclidean => 1.0 / (1.0 + d),
            Self::Cosine => 1.0 - d / 2.0,
            Self::Dot => (1.0 - d) / 2.0,
        }
    }
}

// ---------------------------------------------------------------------------
// `$vectorSearch`.

/// A parsed `$vectorSearch` stage.
#[derive(Debug, Clone)]
pub struct VectorSearch {
    /// `index`.
    pub index: String,
    /// `path`.
    pub path: String,
    /// `queryVector`.
    pub query: Vec<f32>,
    /// `numCandidates` (`None`: exact, or left to the store).
    pub num_candidates: Option<usize>,
    /// `limit`.
    pub limit: usize,
    /// `filter`.
    pub filter: Document,
    /// `exact`.
    pub exact: bool,
}

/// The pre-filter operators Atlas accepts.
const FILTER_OPS: [&str; 10] = [
    "$eq", "$ne", "$gt", "$lt", "$gte", "$lte", "$in", "$nin", "$exists", "$not",
];

/// Checks a `$vectorSearch` filter: Atlas's operators only, on the index's
/// filter fields only.
fn check_filter(f: &Document, declared: &[String], index: &str) -> Result<(), MongoError> {
    for (k, v) in f {
        match k.as_str() {
            "$and" | "$or" | "$nor" => {
                let Bson::Array(a) = v else {
                    return Err(bad(format!("{k} must be an array")));
                };
                if a.is_empty() {
                    return Err(bad(format!("{k} must be a nonempty array")));
                }
                for x in a {
                    let Bson::Document(x) = x else {
                        return Err(bad(format!("{k} entries must be objects")));
                    };
                    check_filter(x, declared, index)?;
                }
            }
            op if op.starts_with('$') => {
                return Err(bad(format!(
                    "Operator {op} is not supported in a $vectorSearch filter"
                )));
            }
            path => {
                if !declared.iter().any(|d| d == path) {
                    return Err(MongoError::new(
                        FILTER_NOT_INDEXED,
                        format!("Path '{path}' needs to be indexed as filter in index '{index}'"),
                    ));
                }
                check_ops(v)?;
            }
        }
    }
    Ok(())
}

/// A field's condition: a value (short-form `$eq`) or operators.
fn check_ops(v: &Bson) -> Result<(), MongoError> {
    let Bson::Document(d) = v else {
        return Ok(());
    };
    if !d.keys().next().is_some_and(|k| k.starts_with('$')) {
        return Ok(());
    }
    for (op, arg) in d {
        if !FILTER_OPS.contains(&op.as_str()) {
            return Err(bad(format!(
                "Operator {op} is not supported in a $vectorSearch filter"
            )));
        }
        match op.as_str() {
            "$not" => {
                let Bson::Document(_) = arg else {
                    return Err(bad("$not needs an object of operators"));
                };
                check_ops(arg)?;
            }
            "$in" | "$nin" => {
                if !matches!(arg, Bson::Array(_)) {
                    return Err(bad(format!("{op} needs an array")));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

impl VectorSearch {
    /// Parses a `$vectorSearch` stage's argument.
    ///
    /// # Errors
    /// 9 when it isn't an object; 2 for a malformed field; 39738 for a bad
    /// `limit` or `numCandidates`; 39662 for the parts the store doesn't
    /// serve.
    pub fn parse(arg: &Bson) -> Result<Self, MongoError> {
        let Bson::Document(spec) = arg else {
            return Err(MongoError::new(
                code::FAILED_TO_PARSE,
                "$vectorSearch must take a nested object",
            ));
        };
        for (k, v) in spec {
            match k.as_str() {
                "index"
                | "path"
                | "queryVector"
                | "numCandidates"
                | "limit"
                | "filter"
                | "exact"
                | "explainOptions"
                | "searchNodePreference" => {}
                "returnStoredSource" => {
                    if v.as_bool() == Some(true) {
                        return Err(unsupported(
                            "returnStoredSource isn't supported on collections stored on the SprigDB engine yet",
                        ));
                    }
                }
                "parentFilter" | "nestedOptions" | "query" | "model" => {
                    return Err(unsupported(format!(
                        "$vectorSearch's {k} isn't supported on collections stored on the SprigDB engine yet"
                    )));
                }
                other => {
                    return Err(bad(format!(
                        "\"$vectorSearch.{other}\" is an unrecognized field"
                    )));
                }
            }
        }
        let index = spec
            .get_str("index")
            .map_err(|_| bad("$vectorSearch requires 'index'"))?
            .to_owned();
        let path = spec
            .get_str("path")
            .map_err(|_| bad("$vectorSearch requires 'path'"))?
            .to_owned();
        let query: Vec<f32> = match spec.get("queryVector") {
            Some(Bson::Array(a)) => {
                #[allow(clippy::cast_possible_truncation)]
                let q: Vec<f32> = a
                    .iter()
                    .map(|x| num(x).map(|f| f as f32))
                    .collect::<Option<_>>()
                    .ok_or_else(|| bad("queryVector must hold numbers"))?;
                q
            }
            Some(Bson::Binary(b)) if b.subtype == BinarySubtype::Vector => {
                match bson::binary::Vector::try_from(b.clone())
                    .map_err(|e| bad(format!("queryVector: {e}")))?
                {
                    bson::binary::Vector::Float32(f) => f,
                    bson::binary::Vector::Int8(i) => i.into_iter().map(f32::from).collect(),
                    bson::binary::Vector::PackedBit(_) => {
                        return Err(unsupported(
                            "int1 (packed bit) query vectors aren't supported on collections stored on the SprigDB engine yet",
                        ));
                    }
                }
            }
            _ => {
                return Err(bad(
                    "$vectorSearch requires 'queryVector' as an array or a BinData vector",
                ));
            }
        };
        if query.is_empty() || !query.iter().all(|x| x.is_finite()) {
            return Err(MongoError::new(
                DIMENSION_MISMATCH,
                "queryVector must hold finite numbers",
            ));
        }
        let limit = spec
            .get("limit")
            .and_then(|v| whole(v, 1, usize::MAX >> 1))
            .ok_or_else(|| {
                MongoError::new(
                    LIMIT_INVALID,
                    "$vectorSearch 'limit' must be a positive whole number",
                )
            })?;
        if limit > MAX_CANDIDATES {
            return Err(MongoError::new(
                LIMIT_INVALID,
                format!("$vectorSearch 'limit' must be at most {MAX_CANDIDATES}"),
            ));
        }
        let exact = match spec.get("exact") {
            None => false,
            Some(Bson::Boolean(b)) => *b,
            Some(_) => return Err(bad("$vectorSearch 'exact' must be a boolean")),
        };
        let num_candidates = match spec.get("numCandidates") {
            None => None,
            Some(_) if exact => {
                return Err(bad("numCandidates is not allowed when exact is true"));
            }
            Some(v) => Some(
                whole(v, 1, MAX_CANDIDATES)
                    .filter(|n| *n >= limit)
                    .ok_or_else(|| {
                        MongoError::new(
                            LIMIT_INVALID,
                            format!(
                                "numCandidates must be a whole number of at least 'limit' and at most {MAX_CANDIDATES}"
                            ),
                        )
                    })?,
            ),
        };
        let filter = match spec.get("filter") {
            None => Document::new(),
            Some(Bson::Document(f)) => f.clone(),
            Some(_) => return Err(bad("$vectorSearch 'filter' must be an object")),
        };
        Ok(Self {
            index,
            path,
            query,
            num_candidates,
            limit,
            filter,
            exact,
        })
    }

    /// The candidates asked of a graph when `numCandidates` is left out:
    /// twenty per result (Atlas's advice), at most 10,000.
    fn candidates(&self) -> usize {
        self.num_candidates
            .unwrap_or_else(|| self.limit.saturating_mul(20))
            .clamp(self.limit, MAX_CANDIDATES)
    }
}

/// A hit: nearest first, ties by `_id` key.
struct Hit {
    distance: f64,
    key: Vec<u8>,
    doc: Document,
}

impl PartialEq for Hit {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for Hit {}
impl PartialOrd for Hit {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Hit {
    fn cmp(&self, o: &Self) -> Ordering {
        self.distance
            .total_cmp(&o.distance)
            .then_with(|| self.key.cmp(&o.key))
    }
}

/// The best `limit` hits (a max-heap of the kept ones).
struct Best {
    limit: usize,
    heap: BinaryHeap<Hit>,
}

impl Best {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            heap: BinaryHeap::with_capacity(limit + 1),
        }
    }

    /// Whether a hit at `distance` with `key` would be kept (checked
    /// before its document is decoded).
    fn admits(&self, distance: f64, key: &[u8]) -> bool {
        self.heap.len() < self.limit
            || self.heap.peek().is_some_and(|w| {
                distance
                    .total_cmp(&w.distance)
                    .then_with(|| key.cmp(&w.key))
                    .is_lt()
            })
    }

    fn offer(&mut self, h: Hit) {
        if self.heap.len() < self.limit {
            self.heap.push(h);
        } else if self.heap.peek().is_some_and(|w| h < *w) {
            self.heap.pop();
            self.heap.push(h);
        }
    }

    fn len(&self) -> usize {
        self.heap.len()
    }

    fn into_sorted(self) -> Vec<Hit> {
        self.heap.into_sorted_vec()
    }
}

/// How the last search on this thread ran (tests and `explain`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SearchNote {
    /// Answered from a graph's candidates.
    pub approximate: bool,
    /// Candidates read back (approximate searches).
    pub candidates: usize,
    /// Documents scanned (exact searches).
    pub scanned: usize,
}

thread_local! {
    static LAST: std::cell::Cell<SearchNote> = const { std::cell::Cell::new(SearchNote {
        approximate: false,
        candidates: 0,
        scanned: 0,
    }) };
}

/// How the last `$vectorSearch` on this thread ran.
#[must_use]
pub fn last_search() -> SearchNote {
    LAST.with(std::cell::Cell::get)
}

impl DocStore {
    /// Installs the node's vector graphs (once; later calls are ignored).
    pub fn set_vector_host(&self, h: Arc<dyn VectorHost>) {
        let _ = self.vectors.set(h);
    }

    /// The node's vector graphs, if installed.
    #[must_use]
    pub fn vector_host(&self) -> Option<&Arc<dyn VectorHost>> {
        self.vectors.get()
    }

    /// Tells the host the graphs collection `c` now has.
    pub(super) fn vector_graphs_changed(
        &self,
        tenant: u64,
        object: u32,
        meta: Option<&super::catalog::CollMeta>,
    ) {
        if let Some(h) = self.vectors.get() {
            let keep: Vec<GraphSpec> = meta
                .map(|m| {
                    m.search_indexes
                        .iter()
                        .flat_map(SearchIndexMeta::graphs)
                        .collect()
                })
                .unwrap_or_default();
            h.retain(tenant, object, &keep);
        }
    }

    /// The graphs `tenant`'s collections have now, as their records say:
    /// a fresh read of the store, never the node's cache of them (another
    /// node may have changed them while it led the unit), for the host's
    /// sweep of graphs no index names any more.
    ///
    /// # Errors
    /// The store failed.
    pub fn graph_catalog(&self, tenant: u64) -> Result<GraphCatalog, MongoError> {
        let p = super::layout::coll_records(tenant, None);
        let end = super::layout::after_prefix(&p);
        let mut t = self.begin(false);
        // The counter and the records: one read that restarts whole
        // (SE2262).
        let read = t.restarting(|t| {
            let counter = t.get(&super::layout::coll_counter(tenant))?;
            Ok((
                counter,
                t.scan(&p, &end, sprig_engine::txn::Dir::Forward, usize::MAX)?,
            ))
        });
        t.rollback();
        let (counter, rows) = read?;
        let n = counter
            .and_then(|v| <[u8; 4]>::try_from(&v[..]).ok())
            .map_or(1, u32::from_be_bytes);
        let mut out = GraphCatalog {
            next_object: super::layout::Space::new(tenant, n).object,
            colls: std::collections::HashMap::new(),
        };
        for (_, v) in rows {
            let Ok(rec) = Document::from_reader(&mut &v[..]) else {
                continue;
            };
            let Some(object) = rec
                .get_i64("n")
                .ok()
                .and_then(|n| u32::try_from(n).ok())
                .map(|n| super::layout::Space::new(tenant, n).object)
            else {
                continue;
            };
            let (db, name) = (
                rec.get_str("db").unwrap_or(""),
                rec.get_str("name").unwrap_or(""),
            );
            let graphs = match super::catalog::CollMeta::from_record(db, name, &rec) {
                Ok(m) => CollGraphs {
                    graphs: m
                        .search_indexes
                        .iter()
                        .flat_map(SearchIndexMeta::graphs)
                        .collect(),
                    next_slot: u32::from(m.next_search) * u32::try_from(MAX_FIELDS).unwrap_or(16),
                },
                // A record this build can't read: none of its graphs is
                // known to be stale.
                Err(_) => CollGraphs {
                    graphs: Vec::new(),
                    next_slot: 0,
                },
            };
            out.colls.insert(object, graphs);
        }
        Ok(out)
    }

    /// The `$vectorSearch` stage over collection `c` (`None`: missing),
    /// reading in `t`. `in_txn`: the reader is a transaction or a kept
    /// snapshot, whose view a graph (at the latest commit) doesn't follow.
    ///
    /// # Errors
    /// As [`VectorSearch::parse`]; 2 for a path the index doesn't hold as
    /// a vector; 39736 for a query of other dimensions; 39737 for a zero
    /// query under `dotProduct`; 39739 for a filter on a field the index
    /// doesn't declare.
    pub(super) fn vector_search(
        &self,
        t: &mut DocTxn,
        tenant: u64,
        c: Option<&Coll>,
        arg: &Bson,
        in_txn: bool,
    ) -> Result<Vec<Document>, MongoError> {
        let vs = VectorSearch::parse(arg)?;
        LAST.with(|l| l.set(SearchNote::default()));
        let Some(c) = c else {
            return Ok(Vec::new());
        };
        // As in Atlas, an index that doesn't exist finds nothing.
        let Some(ix) = c.meta.search_indexes.iter().find(|i| i.name == vs.index) else {
            return Ok(Vec::new());
        };
        let Some(fi) = ix.def.vectors.iter().position(|v| v.path == vs.path) else {
            return Err(bad(format!(
                "Path '{}' needs to be indexed as vector in index '{}'",
                vs.path, vs.index
            )));
        };
        let field = &ix.def.vectors[fi];
        if vs.query.len() != field.dims {
            return Err(MongoError::new(
                DIMENSION_MISMATCH,
                format!(
                    "queryVector has {} dimensions; index '{}' has {}",
                    vs.query.len(),
                    vs.index,
                    field.dims
                ),
            ));
        }
        if field.similarity == Similarity::DotProduct && !nonzero(&vs.query) {
            return Err(MongoError::new(
                METRIC_MISMATCH,
                "a zero queryVector has no direction under dotProduct",
            ));
        }
        check_filter(&vs.filter, &ix.def.filters, &vs.index)?;
        let pred = filter::parse(&vs.filter)?;
        let rank = Rank::of(field.similarity, ix.def.raw_dot);
        let cosine = field.similarity != Similarity::Euclidean;
        let cx = crate::agg::AggExpr { now: self.now() };
        let hits = 'found: {
            if !vs.exact
                && !in_txn
                && let (Some(host), Some(g)) = (self.vectors.get(), ix.graph(fi))
            {
                let ef = vs.candidates();
                let mut want = ef;
                let mut seen: HashSet<Vec<u8>> = HashSet::new();
                let mut best = Best::new(vs.limit);
                let mut read_back = 0usize;
                loop {
                    let Some(keys) =
                        host.candidates(tenant, c.space.object, &g, &vs.query, want, ef.max(want))
                    else {
                        break;
                    };
                    let full = keys.len() >= want;
                    let fresh: VecDeque<Vec<u8>> = keys
                        .into_iter()
                        .filter(|k| seen.insert(k.clone()))
                        .collect();
                    read_back += fresh.len();
                    let plan = Plan {
                        access: Access::Ids(fresh),
                        sorted: false,
                        index: None,
                        bounded: true,
                    };
                    Scan::new(&plan).run(t, c, &pred, &cx, |k, d| {
                        if let Some(v) = vector_in(&d, &field.path, field.dims, cosine) {
                            best.offer(Hit {
                                distance: rank.distance(&vs.query, &v),
                                key: k,
                                doc: d,
                            });
                        }
                        true
                    })?;
                    if best.len() >= vs.limit {
                        LAST.with(|l| {
                            l.set(SearchNote {
                                approximate: true,
                                candidates: read_back,
                                scanned: 0,
                            });
                        });
                        break 'found best.into_sorted();
                    }
                    if !full || want >= MAX_CANDIDATES {
                        // Too few pass the filter and the guard among
                        // everything the graph gave: the search finishes
                        // exactly, so it returns `limit` hits whenever
                        // that many exist.
                        break;
                    }
                    want = (want * 4).min(MAX_CANDIDATES);
                }
            }
            // Exact: every document the filter and the guard pass.
            let mut best = Best::new(vs.limit);
            let mut scanned = 0usize;
            if vs.filter.is_empty() && !super::guard::binds(c) {
                // No filter: read each stored vector from the raw document
                // and decode only the documents that make the list.
                let docs = c.space.docs();
                let hi = super::layout::after_prefix(&docs);
                let mut lo = docs.clone();
                loop {
                    let rows = t.scan(&lo, &hi, sprig_engine::txn::Dir::Forward, 512)?;
                    let full = rows.len() == 512;
                    for (k, v) in &rows {
                        scanned += 1;
                        let Some(x) = stored_vector(v, &field.path, field.dims, cosine) else {
                            continue;
                        };
                        let distance = rank.distance(&vs.query, &x);
                        let key = &k[docs.len()..];
                        if best.admits(distance, key) {
                            best.offer(Hit {
                                distance,
                                key: key.to_vec(),
                                doc: read::decode(v)?,
                            });
                        }
                    }
                    match rows.last() {
                        Some((k, _)) if full => lo = super::layout::after_prefix(k),
                        _ => break,
                    }
                }
                LAST.with(|l| {
                    l.set(SearchNote {
                        approximate: false,
                        candidates: 0,
                        scanned,
                    });
                });
                break 'found best.into_sorted();
            }
            let plan = read::plan(c, &pred, &Want::default())?;
            Scan::new(&plan).run(t, c, &pred, &cx, |k, d| {
                scanned += 1;
                if let Some(v) = vector_in(&d, &field.path, field.dims, cosine) {
                    best.offer(Hit {
                        distance: rank.distance(&vs.query, &v),
                        key: k,
                        doc: d,
                    });
                }
                true
            })?;
            LAST.with(|l| {
                l.set(SearchNote {
                    approximate: false,
                    candidates: 0,
                    scanned,
                });
            });
            best.into_sorted()
        };
        Ok(hits
            .into_iter()
            .map(|h| {
                let mut d = h.doc;
                d.insert(SCORE_FIELD, Bson::Double(rank.score(h.distance)));
                d
            })
            .collect())
    }

    /// The `$listSearchIndexes` stage over collection `c`: `{id, name,
    /// type, status, queryable, latestDefinition}` per index (`{name}` or
    /// `{id}` picks one).
    ///
    /// # Errors
    /// 9 for an argument that isn't an object.
    pub(super) fn list_search_indexes(
        &self,
        tenant: u64,
        c: Option<&Coll>,
        arg: &Bson,
    ) -> Result<Vec<Document>, MongoError> {
        let Bson::Document(spec) = arg else {
            return Err(MongoError::new(
                code::FAILED_TO_PARSE,
                "$listSearchIndexes must take a nested object",
            ));
        };
        let by_name = spec.get_str("name").ok();
        let by_id = spec.get_str("id").ok();
        let Some(c) = c else {
            return Ok(Vec::new());
        };
        let mut out = Self::list_fts(c, by_name, by_id);
        for ix in &c.meta.search_indexes {
            if by_name.is_some_and(|n| n != ix.name) || by_id.is_some_and(|i| i != ix.id) {
                continue;
            }
            // Queryable once every graph of the definition is built; an
            // index searched exactly is ready at once.
            let mut building = false;
            let mut notes = Vec::new();
            if let Some(h) = self.vectors.get() {
                for g in ix.graphs() {
                    match h.state(tenant, c.space.object, &g) {
                        GraphState::Building => building = true,
                        GraphState::Ready => {}
                        GraphState::Exact(why) => notes.push(why),
                    }
                }
            }
            let mut d = doc! {
                "id": &ix.id,
                "name": &ix.name,
                "type": "vectorSearch",
                "status": if building { "BUILDING" } else { "READY" },
                "queryable": !building,
                "latestDefinition": ix.definition.clone(),
            };
            if !notes.is_empty() {
                d.insert("message", notes.join("; "));
            }
            out.push(d);
        }
        Ok(out)
    }

    /// `createSearchIndexes`: the created (or already present) indexes'
    /// `{id, name}`.
    ///
    /// # Errors
    /// 26 for a missing collection; 2 for a malformed specification; 68
    /// for a name taken by another definition; 39740 past
    /// [`MAX_INDEXES`]; 39662 for `search` (full-text) indexes.
    pub async fn create_search_indexes(
        &self,
        tenant: u64,
        name: &Name,
        specs: &[Document],
    ) -> Result<Vec<Document>, MongoError> {
        let mut wanted: Vec<(String, Document)> = Vec::new();
        let mut fts: Vec<(String, Document)> = Vec::new();
        for s in specs {
            let t = s.get_str("type").unwrap_or("search");
            if t == "search" {
                // Full-text: the node's apply-time full-text index
                // (super::text).
                let def = s
                    .get_document("definition")
                    .map_err(|_| bad("a search index needs a 'definition'"))?;
                let n = match s.get("name") {
                    None => "default".to_owned(),
                    Some(Bson::String(n)) if !n.is_empty() => n.clone(),
                    Some(_) => return Err(bad("a search index name must be a nonempty string")),
                };
                fts.push((n, def.clone()));
                continue;
            }
            if t != "vectorSearch" {
                return Err(bad(format!("unknown search index type '{t}'")));
            }
            let def = s
                .get_document("definition")
                .map_err(|_| bad("a search index needs a 'definition'"))?;
            SearchDef::parse(def)?;
            let n = match s.get("name") {
                None => "default".to_owned(),
                Some(Bson::String(n)) if !n.is_empty() => n.clone(),
                Some(_) => return Err(bad("a search index name must be a nonempty string")),
            };
            wanted.push((n, def.clone()));
        }
        if !fts.is_empty() {
            let mut out = self.create_fts_indexes(tenant, name, fts).await?;
            if !wanted.is_empty() {
                out.extend(
                    Box::pin(
                        self.create_search_indexes(
                            tenant,
                            name,
                            &specs
                                .iter()
                                .filter(|s| s.get_str("type").unwrap_or("search") != "search")
                                .cloned()
                                .collect::<Vec<_>>(),
                        ),
                    )
                    .await?,
                );
            }
            return Ok(out);
        }
        let _g = self.ddl_guard(tenant).await;
        let Some(c) = self.coll(tenant, name)? else {
            return Err(MongoError::new(
                code::NAMESPACE_NOT_FOUND,
                format!("Collection '{name}' does not exist."),
            ));
        };
        if c.meta.view().is_some() {
            return Err(MongoError::new(
                166,
                format!("Namespace {name} is a view, not a collection"),
            ));
        }
        self.index_files_allowed(tenant, &c)?;
        let mut meta = c.meta.clone();
        let mut out = Vec::new();
        for (n, def) in wanted {
            if let Some(ex) = meta.search_indexes.iter().find(|i| i.name == n) {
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
            if meta.search_indexes.len() >= MAX_INDEXES {
                return Err(MongoError::new(
                    TOO_MANY_INDEXES,
                    format!("a collection has at most {MAX_INDEXES} vector search indexes"),
                ));
            }
            let ix = SearchIndexMeta {
                id: bson::oid::ObjectId::new().to_hex(),
                name: n,
                slot: meta.next_search,
                def: SearchDef::parse(&def)?,
                definition: def,
            };
            meta.next_search = meta
                .next_search
                .checked_add(1)
                .ok_or_else(|| bad("this collection has used up its search index numbers"))?;
            out.push(doc! {"id": &ix.id, "name": &ix.name});
            meta.search_indexes.push(ix);
        }
        let c = self.replace_meta(tenant, meta).await?;
        self.vector_graphs_changed(tenant, c.space.object, Some(&c.meta));
        Ok(out)
    }

    /// `updateSearchIndex` (by `name`, `id`, or both, which must then name
    /// the same index): a new definition under the same id; its graphs are
    /// built again.
    ///
    /// # Errors
    /// 26 for a missing collection; 27 for a missing index; 2 for a
    /// malformed definition.
    pub async fn update_search_index(
        &self,
        tenant: u64,
        name: &Name,
        which: (Option<&str>, Option<&str>),
        def: &Document,
    ) -> Result<(), MongoError> {
        if self
            .change_fts_index(tenant, name, which, Some(def))
            .await?
        {
            return Ok(());
        }
        let parsed = SearchDef::parse(def)?;
        let _g = self.ddl_guard(tenant).await;
        let Some(c) = self.coll(tenant, name)? else {
            return Err(MongoError::new(
                code::NAMESPACE_NOT_FOUND,
                format!("Collection '{name}' does not exist."),
            ));
        };
        let mut meta = c.meta.clone();
        let Some(ix) = meta.search_indexes.iter_mut().find(|i| i.is(which)) else {
            return Err(MongoError::new(
                code::INDEX_NOT_FOUND,
                format!(
                    "Search index {} not found",
                    which.0.or(which.1).unwrap_or_default()
                ),
            ));
        };
        if ix.definition == *def {
            return Ok(());
        }
        ix.definition = def.clone();
        ix.def = parsed;
        ix.slot = meta.next_search;
        meta.next_search = meta
            .next_search
            .checked_add(1)
            .ok_or_else(|| bad("this collection has used up its search index numbers"))?;
        let c = self.replace_meta(tenant, meta).await?;
        self.vector_graphs_changed(tenant, c.space.object, Some(&c.meta));
        Ok(())
    }

    /// `dropSearchIndex` (by `name`, `id`, or both, which must then name
    /// the same index); a missing index or collection is no error.
    ///
    /// # Errors
    /// The store failed.
    pub async fn drop_search_index(
        &self,
        tenant: u64,
        name: &Name,
        which: (Option<&str>, Option<&str>),
    ) -> Result<(), MongoError> {
        if self.change_fts_index(tenant, name, which, None).await? {
            return Ok(());
        }
        let _g = self.ddl_guard(tenant).await;
        let Some(c) = self.coll(tenant, name)? else {
            return Ok(());
        };
        let mut meta = c.meta.clone();
        let before = meta.search_indexes.len();
        meta.search_indexes.retain(|i| !i.is(which));
        if meta.search_indexes.len() == before {
            return Ok(());
        }
        let c = self.replace_meta(tenant, meta).await?;
        self.vector_graphs_changed(tenant, c.space.object, Some(&c.meta));
        Ok(())
    }
}

/// Whether a pipeline (a `$lookup`'s or a `$facet` branch) holds a search
/// stage at its top level: its name.
#[must_use]
pub fn search_stage_in<'a>(pipeline: impl IntoIterator<Item = &'a Document>) -> Option<&'a str> {
    pipeline.into_iter().find_map(|s| {
        s.keys()
            .find(|k| matches!(k.as_str(), "$vectorSearch" | "$listSearchIndexes"))
            .map(String::as_str)
    })
}

/// 40600 when a `$facet` branch of stage `s` holds a search stage, as
/// MongoDB refuses stages that must read a collection there.
///
/// # Errors
/// As above.
pub fn check_facet(s: &Document) -> Result<(), MongoError> {
    let Ok(f) = s.get_document("$facet") else {
        return Ok(());
    };
    for branch in f.values() {
        let Bson::Array(a) = branch else { continue };
        if let Some(n) = search_stage_in(a.iter().filter_map(Bson::as_document)) {
            return Err(MongoError::new(
                40600,
                format!("{n} is not allowed to be used within a $facet stage"),
            ));
        }
    }
    Ok(())
}

/// Removes the scores the search stages left from final results.
pub fn strip_scores(docs: &mut [Document]) {
    crate::engine::models::strip_scores(docs);
}

#[cfg(test)]
mod tests;
