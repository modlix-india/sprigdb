//! What `FT.*` commands say, without the data: index definitions
//! (`FT.CREATE`'s schema), the query language's vector part (`=>[KNN ...]`)
//! and its tag and numeric filters, `FT.SEARCH`'s options, distances and
//! how Redis prints them.
//!
//! Error texts are Redis 8's where clients look at them; what the engine
//! doesn't offer yet (full-text terms, geo, JSON documents) is
//! `SEARCH_UNSUPPORTED`.

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use sprig_proto_redis::Frame;
use sprig_proto_redis::num::{parse_f64, parse_i64};

/// A refusal: the reply to send.
pub(crate) type Refused<T> = Result<T, Frame>;

/// Redis's error text, as it is (`SEARCH_...` prefixes, no `ERR`).
pub(crate) fn fail(text: impl Into<String>) -> Frame {
    Frame::error(text.into())
}

/// What the engine doesn't offer yet.
pub(crate) fn unsupported(what: &str) -> Frame {
    fail(format!(
        "SEARCH_UNSUPPORTED {what} isn't available on databases stored on the SprigDB engine yet"
    ))
}

fn upper(a: &[u8]) -> String {
    String::from_utf8_lossy(a).to_ascii_uppercase()
}

fn text(a: &[u8]) -> String {
    String::from_utf8_lossy(a).into_owned()
}

/// A vector field's element type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Elem {
    F32,
    F64,
}

impl Elem {
    pub(crate) const fn width(self) -> usize {
        match self {
            Self::F32 => 4,
            Self::F64 => 8,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::F32 => "FLOAT32",
            Self::F64 => "FLOAT64",
        }
    }
}

/// A vector field's distance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Metric {
    /// Squared euclidean distance.
    L2,
    /// `1 - cos`.
    Cosine,
    /// `1 - dot`.
    Ip,
}

impl Metric {
    const fn name(self) -> &'static str {
        match self {
            Self::L2 => "L2",
            Self::Cosine => "COSINE",
            Self::Ip => "IP",
        }
    }
}

/// A `VECTOR` field.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VectorSpec {
    /// `FLAT` or `HNSW` (both searched exactly until the graph is used).
    pub hnsw: bool,
    pub elem: Elem,
    pub dim: usize,
    pub metric: Metric,
    /// HNSW's parameters as declared (shown by `FT.INFO`).
    pub m: u64,
    pub ef_construction: u64,
    pub ef_runtime: u64,
}

impl VectorSpec {
    /// The bytes a stored vector has.
    pub(crate) const fn blob_len(&self) -> usize {
        self.dim * self.elem.width()
    }
}

/// A schema field's type.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Kind {
    Vector(VectorSpec),
    Tag {
        sep: u8,
        case_sensitive: bool,
    },
    Numeric,
    /// Stored and returned; full-text terms aren't searched yet.
    Text,
    /// Stored and returned; geo filters aren't searched yet.
    Geo,
}

/// One schema field.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Field {
    /// The hash field.
    pub identifier: Bytes,
    /// The name queries use (`AS`, else the identifier).
    pub attribute: Bytes,
    pub kind: Kind,
    pub sortable: bool,
}

/// An index definition (`FT.CREATE`'s arguments after the name).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Def {
    /// Key prefixes (`""`: every key).
    pub prefixes: Vec<Bytes>,
    pub fields: Vec<Field>,
}

impl Def {
    /// The field queries call `name`.
    pub(crate) fn field(&self, name: &[u8]) -> Option<(usize, &Field)> {
        self.fields
            .iter()
            .enumerate()
            .find(|(_, f)| f.attribute.as_ref() == name)
    }

    /// The prefixes to scan: none covered by another, sorted.
    pub(crate) fn scan_prefixes(&self) -> Vec<Bytes> {
        let mut p = self.prefixes.clone();
        p.sort();
        p.dedup();
        let mut out: Vec<Bytes> = Vec::new();
        for x in p {
            if !out.iter().any(|o| x.starts_with(o)) {
                out.push(x);
            }
        }
        out
    }
}

/// Parses `FT.CREATE`'s arguments after the index name.
pub(crate) fn parse_create(a: &[Bytes]) -> Refused<Def> {
    let mut i = 0;
    let mut prefixes = Vec::new();
    while i < a.len() {
        let w = upper(&a[i]);
        match w.as_str() {
            "ON" => {
                match a.get(i + 1).map(|t| upper(t)).as_deref() {
                    Some("HASH") => {}
                    Some("JSON") => return Err(unsupported("ON JSON (JSON documents)")),
                    _ => return Err(fail("SEARCH_PARSE_ARGS Unknown argument for ON")),
                }
                i += 2;
            }
            "PREFIX" => {
                let n = a
                    .get(i + 1)
                    .and_then(|n| parse_i64(n))
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| fail("SEARCH_PARSE_ARGS Bad arguments for PREFIX: Could not convert argument to expected type"))?;
                let Some(ps) = a.get(i + 2..i + 2 + n) else {
                    return Err(fail(
                        "SEARCH_PARSE_ARGS Bad arguments for PREFIX: Expected an argument, but none provided",
                    ));
                };
                prefixes.extend(ps.iter().cloned());
                i += 2 + n;
            }
            "FILTER" => return Err(unsupported("FT.CREATE ... FILTER")),
            "TEMPORARY" => return Err(unsupported("FT.CREATE ... TEMPORARY")),
            "LANGUAGE" | "LANGUAGE_FIELD" | "SCORE" | "SCORE_FIELD" | "PAYLOAD_FIELD" => i += 2,
            "MAXTEXTFIELDS" | "NOOFFSETS" | "NOHL" | "NOFIELDS" | "NOFREQS" | "SKIPINITIALSCAN"
            | "ASYNC" => i += 1,
            "STOPWORDS" => {
                let n = a
                    .get(i + 1)
                    .and_then(|n| parse_i64(n))
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| fail("SEARCH_PARSE_ARGS Bad arguments for STOPWORDS"))?;
                i += 2 + n;
            }
            "SCHEMA" => {
                let fields = parse_schema(&a[i + 1..])?;
                if prefixes.is_empty() {
                    prefixes.push(Bytes::new());
                }
                return Ok(Def { prefixes, fields });
            }
            _ => {
                return Err(fail(format!(
                    "SEARCH_PARSE_ARGS Unknown argument `{}`",
                    text(&a[i])
                )));
            }
        }
    }
    Err(fail("SEARCH_PARSE_ARGS No schema found"))
}

fn parse_schema(a: &[Bytes]) -> Refused<Vec<Field>> {
    let mut fields: Vec<Field> = Vec::new();
    let mut i = 0;
    if a.is_empty() {
        return Err(fail("SEARCH_PARSE_ARGS Fields arguments are missing"));
    }
    while i < a.len() {
        let identifier = a[i].clone();
        i += 1;
        let mut attribute = identifier.clone();
        if a.get(i).is_some_and(|t| t.eq_ignore_ascii_case(b"AS")) {
            attribute = a
                .get(i + 1)
                .cloned()
                .ok_or_else(|| fail("SEARCH_PARSE_ARGS Missing AS argument"))?;
            i += 2;
        }
        let Some(ty) = a.get(i).map(|t| upper(t)) else {
            return Err(fail(format!(
                "SEARCH_PARSE_ARGS Field `{}` does not have a type",
                text(&identifier)
            )));
        };
        i += 1;
        let kind = match ty.as_str() {
            "VECTOR" => {
                let (spec, used) = parse_vector(&a[i..])?;
                i += used;
                Kind::Vector(spec)
            }
            "TAG" => {
                let mut sep = b',';
                let mut case_sensitive = false;
                loop {
                    match a.get(i).map(|t| upper(t)).as_deref() {
                        Some("SEPARATOR") => {
                            let s = a.get(i + 1).ok_or_else(|| {
                                fail("SEARCH_PARSE_ARGS Bad arguments for SEPARATOR: Expected an argument, but none provided")
                            })?;
                            if s.len() != 1 {
                                return Err(fail("SEARCH_PARSE_ARGS Tag separator must be a single character. Got `".to_owned() + &text(s) + "`"));
                            }
                            sep = s[0];
                            i += 2;
                        }
                        Some("CASESENSITIVE") => {
                            case_sensitive = true;
                            i += 1;
                        }
                        Some("WITHSUFFIXTRIE" | "INDEXEMPTY" | "INDEXMISSING") => i += 1,
                        _ => break,
                    }
                }
                Kind::Tag {
                    sep,
                    case_sensitive,
                }
            }
            "NUMERIC" => {
                while matches!(a.get(i).map(|t| upper(t)).as_deref(), Some("INDEXMISSING")) {
                    i += 1;
                }
                Kind::Numeric
            }
            "TEXT" => {
                loop {
                    match a.get(i).map(|t| upper(t)).as_deref() {
                        Some("WEIGHT" | "PHONETIC") => i += 2,
                        Some("NOSTEM" | "WITHSUFFIXTRIE" | "INDEXEMPTY" | "INDEXMISSING") => {
                            i += 1;
                        }
                        _ => break,
                    }
                }
                Kind::Text
            }
            "GEO" | "GEOSHAPE" => {
                if a.get(i).is_some_and(|t| {
                    t.eq_ignore_ascii_case(b"SPHERICAL") || t.eq_ignore_ascii_case(b"FLAT")
                }) {
                    i += 1;
                }
                Kind::Geo
            }
            _ => {
                return Err(fail(format!(
                    "SEARCH_PARSE_ARGS Invalid field type for field `{}`",
                    text(&identifier)
                )));
            }
        };
        let mut sortable = false;
        loop {
            match a.get(i).map(|t| upper(t)).as_deref() {
                Some("SORTABLE") => {
                    sortable = true;
                    i += 1;
                    if a.get(i).is_some_and(|t| t.eq_ignore_ascii_case(b"UNF")) {
                        i += 1;
                    }
                }
                Some("NOINDEX") => i += 1,
                _ => break,
            }
        }
        if fields
            .iter()
            .any(|f| f.identifier == identifier || f.attribute == attribute)
        {
            return Err(fail(format!(
                "SEARCH_QUERY_BAD Duplicate field in schema - {}",
                text(&attribute)
            )));
        }
        fields.push(Field {
            identifier,
            attribute,
            kind,
            sortable,
        });
    }
    Ok(fields)
}

/// `VECTOR FLAT|HNSW n name value ...`: the spec and the arguments used.
fn parse_vector(a: &[Bytes]) -> Refused<(VectorSpec, usize)> {
    let algo = a.first().map(|t| upper(t)).unwrap_or_default();
    let hnsw = match algo.as_str() {
        "FLAT" => false,
        "HNSW" => true,
        _ => {
            return Err(fail(
                "SEARCH_PARSE_ARGS Bad arguments for vector similarity algorithm: Unknown argument",
            ));
        }
    };
    let n = a
        .get(1)
        .and_then(|n| parse_i64(n))
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| {
            fail("SEARCH_PARSE_ARGS Bad arguments for vector similarity number of parameters: Could not convert argument to expected type")
        })?;
    if n % 2 != 0 {
        return Err(fail(format!(
            "SEARCH_PARSE_ARGS Bad number of arguments for vector similarity index: got {n} but expected even number as algorithm parameters (should be submitted as named arguments)"
        )));
    }
    let Some(params) = a.get(2..2 + n) else {
        return Err(fail(format!(
            "SEARCH_PARSE_ARGS Expected {n} parameters but got {}",
            a.len().saturating_sub(2)
        )));
    };
    let bad = |name: &str, why: &str| {
        fail(format!(
            "SEARCH_PARSE_ARGS Bad arguments for vector similarity {algo} index `{name}`: {why}"
        ))
    };
    let num = |name: &str, v: &Bytes| -> Refused<u64> {
        parse_i64(v)
            .and_then(|x| u64::try_from(x).ok())
            .ok_or_else(|| bad(name, "Could not convert argument to expected type"))
    };
    let (mut elem, mut dim, mut metric) = (None, None, None);
    let (mut m, mut efc, mut efr) = (16, 200, 10);
    for p in params.chunks(2) {
        let (k, v) = (upper(&p[0]), &p[1]);
        match k.as_str() {
            "TYPE" => {
                elem = Some(match upper(v).as_str() {
                    "FLOAT32" => Elem::F32,
                    "FLOAT64" => Elem::F64,
                    "FLOAT16" | "BFLOAT16" | "INT8" | "UINT8" => {
                        return Err(unsupported(&format!("vector type {}", upper(v))));
                    }
                    _ => return Err(bad("TYPE", "Unknown argument")),
                });
            }
            "DIM" => {
                let d = num("DIM", v)?;
                if d == 0 || d > 32_768 {
                    return Err(bad("DIM", "Value is outside acceptable bounds"));
                }
                dim = usize::try_from(d).ok();
            }
            "DISTANCE_METRIC" => {
                metric = Some(match upper(v).as_str() {
                    "L2" => Metric::L2,
                    "COSINE" => Metric::Cosine,
                    "IP" => Metric::Ip,
                    _ => return Err(bad("DISTANCE_METRIC", "Unknown argument")),
                });
            }
            "INITIAL_CAP" | "BLOCK_SIZE" => {
                num(&k, v)?;
            }
            "M" if hnsw => m = num("M", v)?,
            "EF_CONSTRUCTION" if hnsw => efc = num("EF_CONSTRUCTION", v)?,
            "EF_RUNTIME" if hnsw => efr = num("EF_RUNTIME", v)?,
            "EPSILON" if hnsw => {
                parse_f64(v)
                    .ok_or_else(|| bad("EPSILON", "Could not convert argument to expected type"))?;
            }
            _ => {
                return Err(fail(format!(
                    "SEARCH_PARSE_ARGS Invalid field type for field `{}`",
                    text(&p[0])
                )));
            }
        }
    }
    let missing = |what: &str| {
        fail(format!(
            "SEARCH_PARSE_ARGS Missing mandatory parameter: cannot create {algo} index without specifying {what} argument"
        ))
    };
    let elem = elem.ok_or_else(|| missing("TYPE"))?;
    let dim = dim.ok_or_else(|| missing("DIM"))?;
    let metric = metric.ok_or_else(|| missing("DISTANCE_METRIC"))?;
    Ok((
        VectorSpec {
            hnsw,
            elem,
            dim,
            metric,
            m,
            ef_construction: efc,
            ef_runtime: efr,
        },
        2 + n,
    ))
}

/// A definition as stored: `FT.CREATE`'s arguments after the name, each
/// as a length and its bytes (read back with [`parse_create`]).
pub(crate) fn encode_args(a: &[Bytes]) -> Bytes {
    let mut out = Vec::new();
    out.extend_from_slice(&u32::try_from(a.len()).unwrap_or(u32::MAX).to_be_bytes());
    for x in a {
        out.extend_from_slice(&u32::try_from(x.len()).unwrap_or(u32::MAX).to_be_bytes());
        out.extend_from_slice(x);
    }
    Bytes::from(out)
}

/// The arguments [`encode_args`] stored.
pub(crate) fn decode_args(v: &[u8]) -> Option<Vec<Bytes>> {
    let n = u32::from_be_bytes(v.get(..4)?.try_into().ok()?) as usize;
    let mut at = 4;
    let mut out = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        let l = u32::from_be_bytes(v.get(at..at + 4)?.try_into().ok()?) as usize;
        at += 4;
        out.push(Bytes::copy_from_slice(v.get(at..at + l)?));
        at += l;
    }
    (at == v.len()).then_some(out)
}

// ---------------------------------------------------------------- queries

/// A filter over one document's fields.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Filter {
    All,
    Not(Box<Filter>),
    And(Vec<Filter>),
    Or(Vec<Filter>),
    /// Field index, the wanted tags (as the field compares them).
    Tag(usize, Vec<Vec<u8>>),
    /// Field index, `lo`, `lo` exclusive, `hi`, `hi` exclusive.
    Num(usize, f64, bool, f64, bool),
    /// A query with full-text terms, evaluated by the host ([`TextHost`]).
    Text(TextQ),
}

// ------------------------------------------------------ full-text terms

/// A schema field as the host sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextField {
    /// The name queries use.
    pub name: String,
    /// What it is.
    pub kind: TextKind,
}

/// A field's kind for the host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextKind {
    /// `TEXT`.
    Text,
    /// `TAG`.
    Tag {
        /// The separator.
        sep: u8,
        /// `CASESENSITIVE`.
        case_sensitive: bool,
    },
    /// `NUMERIC`.
    Numeric,
    /// Anything else (vectors, geo): not searchable as text.
    Other,
}

/// The node's full-text evaluation (the gateway's search library): this
/// crate keeps no word rules of its own.
pub trait TextHost: Send + Sync {
    /// Compiles a query text with full-text terms against `fields`.
    ///
    /// # Errors
    /// Redis Search's error text (`SEARCH_SYNTAX ...`).
    fn compile(
        &self,
        query: &str,
        fields: &[TextField],
        params: &[(String, String)],
        dialect: u32,
    ) -> Result<Arc<dyn TextFilter>, String>;
}

/// One compiled full-text query.
pub trait TextFilter: Send + Sync {
    /// Counts one document of the index (term statistics for scores).
    fn observe(&self, raw: &[Option<Bytes>]);
    /// The document's statistics for its score when it matches.
    fn matches(&self, raw: &[Option<Bytes>]) -> Option<Vec<u32>>;
    /// The scores of the matched documents, from their statistics.
    fn scores(&self, stats: &[Vec<u32>]) -> Vec<f64>;
}

/// A compiled full-text query in a [`Filter`].
#[derive(Clone)]
pub(crate) struct TextQ(pub Arc<dyn TextFilter>);

impl std::fmt::Debug for TextQ {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TextQ")
    }
}

impl PartialEq for TextQ {
    fn eq(&self, o: &Self) -> bool {
        Arc::ptr_eq(&self.0, &o.0)
    }
}

static TEXT_HOST: OnceLock<Arc<dyn TextHost>> = OnceLock::new();

/// Installs the node's full-text evaluation (once).
pub fn set_text_host(h: Arc<dyn TextHost>) {
    let _ = TEXT_HOST.set(h);
}

fn text_fields(def: &Def) -> Vec<TextField> {
    def.fields
        .iter()
        .map(|f| TextField {
            name: String::from_utf8_lossy(&f.attribute).into_owned(),
            kind: match &f.kind {
                Kind::Text => TextKind::Text,
                Kind::Tag {
                    sep,
                    case_sensitive,
                } => TextKind::Tag {
                    sep: *sep,
                    case_sensitive: *case_sensitive,
                },
                Kind::Numeric => TextKind::Numeric,
                _ => TextKind::Other,
            },
        })
        .collect()
}

/// `=>[KNN k @field $vec ...]`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Knn {
    pub k: usize,
    /// The vector field's index.
    pub field: usize,
    pub query: Vec<f64>,
    /// The score's name (`AS`, else `__<field>_score`).
    pub alias: Bytes,
}

/// A parsed query.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Query {
    pub filter: Filter,
    pub knn: Option<Knn>,
}

/// What a query's text may use: parameters and the dialect.
pub(crate) struct Ctx<'a> {
    pub def: &'a Def,
    pub params: &'a [(Bytes, Bytes)],
    pub dialect: u32,
}

impl Ctx<'_> {
    fn param(&self, name: &str) -> Refused<&Bytes> {
        self.params
            .iter()
            .find(|(k, _)| k.as_ref() == name.as_bytes())
            .map(|(_, v)| v)
            .ok_or_else(|| {
                fail(format!(
                    "SEARCH_PARAM_NOT_FOUND Parameter not found `{name}`"
                ))
            })
    }
}

fn syntax_at(off: usize, near: &str) -> Frame {
    fail(format!(
        "SEARCH_SYNTAX Syntax error at offset {off} near {near}"
    ))
}

/// Most `(` and `-` a query may nest: the parser recurses once per level,
/// so a deeper query would exhaust the worker's stack.
pub(crate) const MAX_QUERY_DEPTH: usize = 64;

/// Longest query text, in bytes.
pub(crate) const MAX_QUERY_BYTES: usize = 64 * 1024;

/// Parses `FT.SEARCH`'s query text.
pub(crate) fn parse_query(q: &[u8], cx: &Ctx<'_>) -> Refused<Query> {
    if q.len() > MAX_QUERY_BYTES {
        return Err(fail(format!(
            "SEARCH_QUERY_BAD Query is too long: {} bytes, at most {MAX_QUERY_BYTES}",
            q.len()
        )));
    }
    let s = String::from_utf8_lossy(q).into_owned();
    // `<filter>=>[KNN ...]`: the vector part is the last `=>[` at depth 0.
    let (filter_text, knn_text, knn_at) = match find_knn(&s) {
        Some(at) => (&s[..at], Some(&s[at + 2..]), at),
        None => (s.as_str(), None, 0),
    };
    if knn_text.is_some() && cx.dialect < 2 {
        return Err(syntax_at(knn_at, ">["));
    }
    let mut p = FilterParser {
        s: filter_text.as_bytes(),
        at: 0,
        cx,
        depth: 0,
    };
    let native = p.union().and_then(|f| {
        p.ws();
        if p.at < p.s.len() {
            Err(syntax_at(p.at, &near(&s, p.at)))
        } else {
            Ok(f)
        }
    });
    let filter = match native {
        Ok(f) => f,
        // Full-text terms: the host's query language and word rules.
        Err(e) => match TEXT_HOST.get() {
            Some(h) if knn_text.is_none() => {
                let params: Vec<(String, String)> = cx
                    .params
                    .iter()
                    .map(|(k, v)| {
                        (
                            String::from_utf8_lossy(k).into_owned(),
                            String::from_utf8_lossy(v).into_owned(),
                        )
                    })
                    .collect();
                match h.compile(filter_text, &text_fields(cx.def), &params, cx.dialect) {
                    Ok(t) => Filter::Text(TextQ(t)),
                    // The native parser's error, unless it only refused the
                    // full-text terms.
                    Err(m) if format!("{e:?}").contains("full-text search terms") => {
                        return Err(fail(m));
                    }
                    Err(_) => return Err(e),
                }
            }
            _ => return Err(e),
        },
    };
    let knn = match knn_text {
        Some(t) => Some(parse_knn(t, knn_at + 2, cx)?),
        None => None,
    };
    Ok(Query { filter, knn })
}

fn near(s: &str, at: usize) -> String {
    s.get(at..).unwrap_or("").chars().take(2).collect()
}

fn find_knn(s: &str) -> Option<usize> {
    // The vector part ends the query: `<filter>=>[...]`. (Parentheses
    // can't be counted: `(4` opens nothing inside a numeric range.)
    let at = s.rfind("=>[")?;
    s.trim_end().ends_with(']').then_some(at)
}

/// `[KNN k @field $vec [EF_RUNTIME n] [EPSILON e] [AS name]]` (from `[`).
fn parse_knn(t: &str, base: usize, cx: &Ctx<'_>) -> Refused<Knn> {
    let inner = t
        .trim_end()
        .strip_prefix('[')
        .and_then(|x| x.strip_suffix(']'))
        .ok_or_else(|| syntax_at(base, &t.chars().take(2).collect::<String>()))?;
    let words: Vec<&str> = inner.split_whitespace().collect();
    let off = |w: &str| base + 1 + inner.find(w).unwrap_or(0);
    if !words.first().is_some_and(|w| w.eq_ignore_ascii_case("KNN")) {
        return Err(syntax_at(
            base + 1,
            &inner.chars().take(2).collect::<String>(),
        ));
    }
    let k_word = words.get(1).copied().unwrap_or("");
    let k_text = match k_word.strip_prefix('$') {
        Some(p) => text(cx.param(p)?),
        None => k_word.to_owned(),
    };
    let k = k_text
        .parse::<u64>()
        .ok()
        .and_then(|k| usize::try_from(k).ok())
        .ok_or_else(|| syntax_at(off(k_word), k_word))?;
    let f_word = words.get(2).copied().unwrap_or("");
    let Some(fname) = f_word.strip_prefix('@') else {
        return Err(syntax_at(off(f_word), f_word));
    };
    let Some((field, f)) = cx.def.field(fname.as_bytes()) else {
        return Err(fail(format!(
            "SEARCH_SYNTAX Unknown field at offset {} near {fname}",
            off(f_word)
        )));
    };
    let Kind::Vector(spec) = &f.kind else {
        return Err(fail(format!(
            "SEARCH_SYNTAX Expected a VECTOR field at offset {} near {fname}",
            off(f_word)
        )));
    };
    let v_word = words.get(3).copied().unwrap_or("");
    let Some(vname) = v_word.strip_prefix('$') else {
        return Err(syntax_at(off(v_word), v_word));
    };
    let blob = cx.param(vname)?;
    if blob.len() != spec.blob_len() {
        return Err(fail(format!(
            "SEARCH_QUERY_BAD Error parsing vector similarity query: query vector blob size ({}) does not match index's expected size ({}).",
            blob.len(),
            spec.blob_len()
        )));
    }
    let query = floats(blob, spec.elem);
    let mut alias = Bytes::from(format!("__{}_score", text(&f.attribute)));
    let mut i = 4;
    while i < words.len() {
        let w = words[i];
        let val = words.get(i + 1).copied();
        match w.to_ascii_uppercase().as_str() {
            "AS" => {
                let a = val.ok_or_else(|| syntax_at(off(w), w))?;
                alias = Bytes::from(a.to_owned());
            }
            "EF_RUNTIME" | "EPSILON" | "HYBRID_POLICY" | "BATCH_SIZE" => {
                let v = val.ok_or_else(|| syntax_at(off(w), w))?;
                if let Some(p) = v.strip_prefix('$') {
                    cx.param(p)?;
                }
            }
            _ => return Err(syntax_at(off(w), w)),
        }
        i += 2;
    }
    Ok(Knn {
        k,
        field,
        query,
        alias,
    })
}

/// A blob of `elem` values, as doubles.
pub(crate) fn floats(b: &[u8], elem: Elem) -> Vec<f64> {
    match elem {
        Elem::F32 => b
            .chunks_exact(4)
            .map(|c| f64::from(f32::from_le_bytes([c[0], c[1], c[2], c[3]])))
            .collect(),
        Elem::F64 => b
            .chunks_exact(8)
            .map(|c| f64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]))
            .collect(),
    }
}

/// The distance Redis reports between `a` and `b` (`NaN` for a cosine
/// with a zero vector), rounded to the field's element type.
pub(crate) fn distance(metric: Metric, elem: Elem, a: &[f64], b: &[f64]) -> f64 {
    let d = match metric {
        Metric::L2 => a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum::<f64>(),
        Metric::Ip => 1.0 - a.iter().zip(b).map(|(x, y)| x * y).sum::<f64>(),
        Metric::Cosine => {
            let dot: f64 = a.iter().zip(b).map(|(x, y)| x * y).sum();
            let na: f64 = a.iter().map(|x| x * x).sum::<f64>().sqrt();
            let nb: f64 = b.iter().map(|x| x * x).sum::<f64>().sqrt();
            if na == 0.0 || nb == 0.0 {
                f64::NAN
            } else {
                1.0 - dot / (na * nb)
            }
        }
    };
    match elem {
        #[allow(clippy::cast_possible_truncation)]
        Elem::F32 => f64::from(d as f32),
        Elem::F64 => d,
    }
}

/// A number as C's `%.12g` prints it (how Redis prints scores).
pub(crate) fn fmt_g12(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if x == 0.0 {
        return if x.is_sign_negative() {
            "-0".into()
        } else {
            "0".into()
        };
    }
    let e = format!("{x:.11e}");
    let (mant, exp) = e.split_once('e').unwrap_or((&e, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    if (-4..12).contains(&exp) {
        let decimals = usize::try_from(11 - exp).unwrap_or(0);
        let f = format!("{x:.decimals$}");
        trim_zeros(&f)
    } else {
        let m = trim_zeros(mant);
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{m}e{sign}{:02}", exp.unsigned_abs())
    }
}

fn trim_zeros(s: &str) -> String {
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_owned()
    } else {
        s.to_owned()
    }
}

struct FilterParser<'a, 'c> {
    s: &'a [u8],
    at: usize,
    cx: &'c Ctx<'c>,
    /// Open `(` and `-` around the term being parsed ([`MAX_QUERY_DEPTH`]).
    depth: usize,
}

impl FilterParser<'_, '_> {
    fn ws(&mut self) {
        while self.at < self.s.len() && self.s[self.at].is_ascii_whitespace() {
            self.at += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.s.get(self.at).copied()
    }

    fn err_here(&self) -> Frame {
        let s = String::from_utf8_lossy(self.s);
        syntax_at(self.at, &near(&s, self.at))
    }

    /// One more level of `(` or `-`, refused past [`MAX_QUERY_DEPTH`].
    fn enter(&mut self) -> Refused<()> {
        if self.depth >= MAX_QUERY_DEPTH {
            return Err(fail(format!(
                "SEARCH_QUERY_BAD Query is nested too deeply at offset {}: at most {MAX_QUERY_DEPTH} levels of '(' and '-'",
                self.at
            )));
        }
        self.depth += 1;
        Ok(())
    }

    fn union(&mut self) -> Refused<Filter> {
        let mut parts = vec![self.intersect()?];
        loop {
            self.ws();
            if self.peek() == Some(b'|') {
                self.at += 1;
                parts.push(self.intersect()?);
            } else {
                break;
            }
        }
        Ok(if parts.len() == 1 {
            parts.pop().unwrap_or(Filter::All)
        } else {
            Filter::Or(parts)
        })
    }

    fn intersect(&mut self) -> Refused<Filter> {
        let mut parts = Vec::new();
        loop {
            self.ws();
            match self.peek() {
                None | Some(b'|' | b')') => break,
                _ => parts.push(self.unary()?),
            }
        }
        match parts.len() {
            0 => Err(self.err_here()),
            1 => Ok(parts.pop().unwrap_or(Filter::All)),
            _ => Ok(Filter::And(parts)),
        }
    }

    fn unary(&mut self) -> Refused<Filter> {
        self.ws();
        match self.peek() {
            Some(b'-') => {
                self.enter()?;
                self.at += 1;
                let f = self.unary();
                self.depth -= 1;
                Ok(Filter::Not(Box::new(f?)))
            }
            Some(b'(') => {
                self.enter()?;
                self.at += 1;
                let f = self.union();
                self.depth -= 1;
                let f = f?;
                self.ws();
                if self.peek() != Some(b')') {
                    return Err(self.err_here());
                }
                self.at += 1;
                Ok(f)
            }
            Some(b'*') => {
                self.at += 1;
                Ok(Filter::All)
            }
            Some(b'@') => self.field_term(),
            Some(_) => Err(unsupported("full-text search terms")),
            None => Err(self.err_here()),
        }
    }

    fn field_term(&mut self) -> Refused<Filter> {
        let start = self.at;
        self.at += 1;
        let name_from = self.at;
        while self.at < self.s.len()
            && (self.s[self.at].is_ascii_alphanumeric() || matches!(self.s[self.at], b'_' | b'.'))
        {
            self.at += 1;
        }
        let name = &self.s[name_from..self.at];
        self.ws();
        if self.peek() != Some(b':') {
            return Err(self.err_here());
        }
        self.at += 1;
        self.ws();
        let Some((idx, f)) = self.cx.def.field(name) else {
            return Err(fail(format!(
                "SEARCH_SYNTAX Unknown field at offset {} near {}",
                start,
                text(name)
            )));
        };
        match (self.peek(), &f.kind) {
            (Some(b'{'), Kind::Tag { case_sensitive, .. }) => {
                let cs = *case_sensitive;
                self.at += 1;
                let mut tags = Vec::new();
                let mut cur = Vec::new();
                loop {
                    match self.peek() {
                        None => return Err(self.err_here()),
                        Some(b'\\') => {
                            if let Some(&c) = self.s.get(self.at + 1) {
                                cur.push(c);
                            }
                            self.at += 2;
                        }
                        Some(c @ (b'|' | b'}')) => {
                            self.at += 1;
                            tags.push(self.tag_value(&cur, cs)?);
                            cur.clear();
                            if c == b'}' {
                                break;
                            }
                        }
                        Some(c) => {
                            cur.push(c);
                            self.at += 1;
                        }
                    }
                }
                Ok(Filter::Tag(idx, tags))
            }
            (Some(b'['), Kind::Numeric) => {
                self.at += 1;
                let close = self.s[self.at..]
                    .iter()
                    .position(|&c| c == b']')
                    .ok_or_else(|| self.err_here())?;
                let inner = String::from_utf8_lossy(&self.s[self.at..self.at + close]).into_owned();
                let words: Vec<&str> = inner.split_whitespace().collect();
                if words.len() != 2 {
                    return Err(self.err_here());
                }
                let (lo, lx) = self.bound(words[0])?;
                let (hi, hx) = self.bound(words[1])?;
                self.at += close + 1;
                Ok(Filter::Num(idx, lo, lx, hi, hx))
            }
            (_, Kind::Text) => Err(unsupported("full-text search terms")),
            (_, Kind::Geo) => Err(unsupported("geo filters")),
            (_, Kind::Vector(_)) => Err(unsupported("VECTOR_RANGE queries")),
            _ => Err(self.err_here()),
        }
    }

    fn tag_value(&self, raw: &[u8], case_sensitive: bool) -> Refused<Vec<u8>> {
        let t = trim_ascii(raw);
        let v = if let Some(p) = t.strip_prefix(b"$") {
            if self.cx.dialect >= 2 {
                self.cx.param(&text(p))?.to_vec()
            } else {
                t.to_vec()
            }
        } else {
            t.to_vec()
        };
        Ok(if case_sensitive {
            v
        } else {
            v.to_ascii_lowercase()
        })
    }

    fn bound(&self, w: &str) -> Refused<(f64, bool)> {
        let (excl, w) = match w.strip_prefix('(') {
            Some(r) => (true, r),
            None => (false, w),
        };
        let w = match w.strip_prefix('$') {
            Some(p) => text(self.cx.param(p)?),
            None => w.to_owned(),
        };
        let v = match w.to_ascii_lowercase().as_str() {
            "inf" | "+inf" => f64::INFINITY,
            "-inf" => f64::NEG_INFINITY,
            other => other.parse::<f64>().map_err(|_| {
                fail(format!(
                    "SEARCH_SYNTAX Expecting numeric or parameter at offset {} near {w}",
                    self.at
                ))
            })?,
        };
        Ok((v, excl))
    }
}

fn trim_ascii(b: &[u8]) -> &[u8] {
    let s = b
        .iter()
        .position(|c| !c.is_ascii_whitespace())
        .unwrap_or(b.len());
    let e = b
        .iter()
        .rposition(|c| !c.is_ascii_whitespace())
        .map_or(s, |e| e + 1);
    &b[s..e.max(s)]
}

/// The tags a stored value holds, as field `kind` compares them.
pub(crate) fn tags_of(v: &[u8], kind: &Kind) -> Vec<Vec<u8>> {
    let Kind::Tag {
        sep,
        case_sensitive,
    } = kind
    else {
        return Vec::new();
    };
    v.split(|c| c == sep)
        .map(trim_ascii)
        .filter(|t| !t.is_empty())
        .map(|t| {
            if *case_sensitive {
                t.to_vec()
            } else {
                t.to_ascii_lowercase()
            }
        })
        .collect()
}

/// A document's indexed values, by schema field.
#[derive(Debug, Clone, Default)]
pub(crate) struct Doc {
    /// Raw values (`None`: absent).
    pub raw: Vec<Option<Bytes>>,
    /// Parsed numbers (NUMERIC fields).
    pub nums: Vec<Option<f64>>,
}

/// Why a hash is not a document of the index (Redis's indexing failure).
pub(crate) fn index_error(def: &Def, raw: &[Option<Bytes>]) -> Option<String> {
    for (f, v) in def.fields.iter().zip(raw) {
        let Some(v) = v else { continue };
        match &f.kind {
            Kind::Vector(s) if v.len() != s.blob_len() => {
                return Some(format!(
                    "SEARCH_VECTOR_BLOB_SIZE_MISMATCH Could not add vector with blob size {} (expected size {})",
                    v.len(),
                    s.blob_len()
                ));
            }
            Kind::Numeric if parse_num(v).is_none() => {
                return Some(format!(
                    "SEARCH_NUMERIC_VALUE_INVALID Invalid numeric value: '{}'",
                    text(v)
                ));
            }
            _ => {}
        }
    }
    None
}

fn parse_num(v: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(v).ok()?.trim();
    match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" => Some(f64::INFINITY),
        "-inf" => Some(f64::NEG_INFINITY),
        _ => s.parse::<f64>().ok().filter(|x| !x.is_nan()),
    }
}

impl Doc {
    /// A document from its raw values (after [`index_error`] said none).
    pub(crate) fn new(def: &Def, raw: Vec<Option<Bytes>>) -> Self {
        let nums = def
            .fields
            .iter()
            .zip(&raw)
            .map(|(f, v)| match (&f.kind, v) {
                (Kind::Numeric, Some(v)) => parse_num(v),
                _ => None,
            })
            .collect();
        Self { raw, nums }
    }

    /// Whether the document passes `f`.
    pub(crate) fn passes(&self, def: &Def, f: &Filter) -> bool {
        match f {
            Filter::All => true,
            Filter::Not(x) => !self.passes(def, x),
            Filter::And(v) => v.iter().all(|x| self.passes(def, x)),
            Filter::Or(v) => v.iter().any(|x| self.passes(def, x)),
            Filter::Tag(i, want) => self.raw.get(*i).and_then(Option::as_ref).is_some_and(|v| {
                let have = tags_of(v, &def.fields[*i].kind);
                want.iter().any(|w| have.contains(w))
            }),
            Filter::Text(t) => t.0.matches(&self.raw).is_some(),
            Filter::Num(i, lo, lx, hi, hx) => {
                self.nums.get(*i).copied().flatten().is_some_and(|x| {
                    (if *lx { x > *lo } else { x >= *lo }) && (if *hx { x < *hi } else { x <= *hi })
                })
            }
        }
    }
}

// ------------------------------------------------------------ FT.SEARCH

/// `FT.SEARCH`'s options after the query.
#[derive(Debug, Clone, Default)]
pub(crate) struct Opts {
    pub params: Vec<(Bytes, Bytes)>,
    pub dialect: u32,
    pub sortby: Option<(Bytes, bool)>,
    /// `RETURN` fields and their output names.
    pub ret: Option<Vec<(Bytes, Bytes)>>,
    pub offset: usize,
    pub num: usize,
    pub nocontent: bool,
    pub withscores: bool,
}

/// Parses `FT.SEARCH`'s options.
pub(crate) fn parse_opts(a: &[Bytes]) -> Refused<Opts> {
    let mut o = Opts {
        dialect: 1,
        num: 10,
        ..Opts::default()
    };
    let count = |a: &[Bytes], i: usize, what: &str| -> Refused<usize> {
        a.get(i)
            .and_then(|n| parse_i64(n))
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| fail(format!("SEARCH_PARSE_ARGS Bad arguments for {what}: Could not convert argument to expected type")))
    };
    let mut i = 0;
    while i < a.len() {
        match upper(&a[i]).as_str() {
            "NOCONTENT" => {
                o.nocontent = true;
                i += 1;
            }
            "WITHSCORES" => {
                o.withscores = true;
                i += 1;
            }
            "VERBATIM" | "NOSTOPWORDS" | "WITHPAYLOADS" | "WITHSORTKEYS" | "EXPLAINSCORE"
            | "INORDER" => i += 1,
            "TIMEOUT" | "SLOP" | "LANGUAGE" | "EXPANDER" | "SCORER" | "PAYLOAD" => i += 2,
            "DIALECT" => {
                let d = count(a, i + 1, "DIALECT")?;
                if !(1..=4).contains(&d) {
                    return Err(fail(
                        "SEARCH_PARSE_ARGS DIALECT requested version is out of range (1-4)",
                    ));
                }
                o.dialect = u32::try_from(d).unwrap_or(2);
                i += 2;
            }
            "PARAMS" => {
                let n = count(a, i + 1, "PARAMS")?;
                if n % 2 != 0 {
                    return Err(fail(
                        "SEARCH_ADD_ARGS Parameters must be specified in PARAM VALUE pairs",
                    ));
                }
                let Some(ps) = a.get(i + 2..i + 2 + n) else {
                    return Err(fail(
                        "SEARCH_PARSE_ARGS Bad arguments for PARAMS: Not enough arguments",
                    ));
                };
                o.params = ps.chunks(2).map(|c| (c[0].clone(), c[1].clone())).collect();
                i += 2 + n;
            }
            "SORTBY" => {
                let f = a.get(i + 1).cloned().ok_or_else(|| {
                    fail("SEARCH_PARSE_ARGS Bad arguments for SORTBY: Expected an argument, but none provided")
                })?;
                let f = Bytes::from(f.strip_prefix(b"@").unwrap_or(&f).to_vec());
                let mut asc = true;
                i += 2;
                match a.get(i).map(|t| upper(t)).as_deref() {
                    Some("ASC") => i += 1,
                    Some("DESC") => {
                        asc = false;
                        i += 1;
                    }
                    _ => {}
                }
                o.sortby = Some((f, asc));
            }
            "LIMIT" => {
                o.offset = count(a, i + 1, "LIMIT")?;
                o.num = count(a, i + 2, "LIMIT")?;
                i += 3;
            }
            "RETURN" => {
                let n = count(a, i + 1, "RETURN")?;
                let Some(fs) = a.get(i + 2..i + 2 + n) else {
                    return Err(fail(
                        "SEARCH_PARSE_ARGS Bad arguments for RETURN: Not enough arguments",
                    ));
                };
                let mut ret = Vec::new();
                let mut j = 0;
                while j < fs.len() {
                    let f = Bytes::from(fs[j].strip_prefix(b"@").unwrap_or(&fs[j]).to_vec());
                    if fs.get(j + 1).is_some_and(|t| t.eq_ignore_ascii_case(b"AS")) {
                        let alias = fs.get(j + 2).cloned().unwrap_or_else(|| f.clone());
                        ret.push((f, alias));
                        j += 3;
                    } else {
                        ret.push((f.clone(), f));
                        j += 1;
                    }
                }
                o.ret = Some(ret);
                i += 2 + n;
            }
            "INKEYS" | "INFIELDS" | "FILTER" | "GEOFILTER" | "SUMMARIZE" | "HIGHLIGHT" => {
                return Err(unsupported(&format!("FT.SEARCH ... {}", upper(&a[i]))));
            }
            _ => {
                return Err(fail(format!(
                    "SEARCH_PARSE_ARGS Unknown argument `{}` at position {}",
                    text(&a[i]),
                    i + 2
                )));
            }
        }
    }
    Ok(o)
}

/// `FT.INFO`'s `attributes` entry for field `f`.
pub(crate) fn attribute_info(f: &Field) -> Frame {
    let b = |s: &str| Frame::bulk(Bytes::from(s.to_owned()));
    let mut v = vec![
        b("identifier"),
        Frame::Bulk(f.identifier.clone()),
        b("attribute"),
        Frame::Bulk(f.attribute.clone()),
        b("type"),
    ];
    match &f.kind {
        Kind::Vector(s) => {
            v.extend([
                b("VECTOR"),
                b("algorithm"),
                b(if s.hnsw { "HNSW" } else { "FLAT" }),
                b("data_type"),
                b(s.elem.name()),
                b("dim"),
                Frame::Integer(i64::try_from(s.dim).unwrap_or(i64::MAX)),
                b("distance_metric"),
                b(s.metric.name()),
            ]);
            if s.hnsw {
                let n = |x: u64| Frame::Integer(i64::try_from(x).unwrap_or(i64::MAX));
                v.extend([
                    b("M"),
                    n(s.m),
                    b("ef_construction"),
                    n(s.ef_construction),
                    b("ef_runtime"),
                    n(s.ef_runtime),
                ]);
            }
        }
        Kind::Tag { sep, .. } => {
            v.extend([
                b("TAG"),
                b("SEPARATOR"),
                Frame::Bulk(Bytes::from(vec![*sep])),
            ]);
        }
        Kind::Numeric => v.push(b("NUMERIC")),
        Kind::Text => v.extend([b("TEXT"), b("WEIGHT"), b("1")]),
        Kind::Geo => v.push(b("GEO")),
    }
    if f.sortable {
        v.push(b("SORTABLE"));
        // Numbers are never normalized: Redis shows them as UNF.
        if matches!(f.kind, Kind::Numeric) {
            v.push(b("UNF"));
        }
    }
    Frame::Array(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &[&str]) -> Vec<Bytes> {
        s.iter().map(|x| Bytes::from((*x).to_owned())).collect()
    }

    #[test]
    fn scores_print_as_redis_prints_them() {
        for (x, want) in [
            (0.0, "0"),
            (1.0, "1"),
            (0.75, "0.75"),
            (16.0, "16"),
            (f64::from(0.029_925_525_f32), "0.0299255251884"),
            (f64::from(0.537_f32), "0.537000000477"),
            (f64::from(-1.441_295_5e31_f32), "-1.44129550658e+31"),
            (f64::NAN, "nan"),
            (123_456_789_012.0, "123456789012"),
            (1_234_567_890_123.0, "1.23456789012e+12"),
            (0.000_012_5, "1.25e-05"),
        ] {
            assert_eq!(fmt_g12(x), want, "{x}");
        }
    }

    #[test]
    fn definitions_round_trip_and_refuse_as_redis() {
        let a = args(&[
            "ON",
            "HASH",
            "PREFIX",
            "2",
            "a:",
            "b:",
            "SCHEMA",
            "v",
            "VECTOR",
            "HNSW",
            "10",
            "TYPE",
            "FLOAT32",
            "DIM",
            "3",
            "DISTANCE_METRIC",
            "COSINE",
            "M",
            "8",
            "EF_CONSTRUCTION",
            "100",
            "t",
            "AS",
            "tt",
            "TAG",
            "SEPARATOR",
            "|",
            "n",
            "NUMERIC",
            "SORTABLE",
        ]);
        let d = parse_create(&a).unwrap();
        assert_eq!(d.prefixes.len(), 2);
        assert_eq!(d.fields.len(), 3);
        assert!(matches!(&d.fields[0].kind, Kind::Vector(s) if s.hnsw && s.dim == 3 && s.m == 8));
        assert_eq!(d.field(b"tt").unwrap().0, 1);
        assert!(d.fields[2].sortable);
        assert_eq!(decode_args(&encode_args(&a)).unwrap(), a);
        let err = |a: &[&str]| match parse_create(&args(a)) {
            Err(Frame::Error(e)) => String::from_utf8_lossy(&e).into_owned(),
            other => panic!("{other:?}"),
        };
        let v = |rest: &[&str]| {
            let mut x = vec!["SCHEMA", "v", "VECTOR"];
            x.extend_from_slice(rest);
            err(&x)
        };
        assert!(
            v(&[
                "FLAT",
                "5",
                "TYPE",
                "FLOAT32",
                "DIM",
                "3",
                "DISTANCE_METRIC"
            ])
            .contains("got 5 but expected even number")
        );
        assert!(
            v(&[
                "IVF",
                "6",
                "TYPE",
                "FLOAT32",
                "DIM",
                "3",
                "DISTANCE_METRIC",
                "L2"
            ])
            .contains("algorithm: Unknown argument")
        );
        assert!(
            v(&[
                "FLAT",
                "8",
                "TYPE",
                "FLOAT32",
                "DIM",
                "3",
                "DISTANCE_METRIC",
                "L2"
            ])
            .contains("Expected 8 parameters but got 6")
        );
        assert!(
            v(&[
                "FLAT",
                "6",
                "TYPE",
                "FLOAT32",
                "DIM",
                "0",
                "DISTANCE_METRIC",
                "L2"
            ])
            .contains("`DIM`: Value is outside acceptable bounds")
        );
        assert!(
            v(&[
                "FLAT",
                "6",
                "TYPE",
                "FLOAT32",
                "DIM",
                "x",
                "DISTANCE_METRIC",
                "L2"
            ])
            .contains("`DIM`: Could not convert")
        );
        assert!(
            v(&[
                "FLAT",
                "6",
                "TYPE",
                "FLOAT32",
                "DIM",
                "3",
                "DISTANCE_METRIC",
                "XX"
            ])
            .contains("`DISTANCE_METRIC`: Unknown argument")
        );
        assert!(
            v(&["FLAT", "4", "TYPE", "FLOAT32", "DIM", "3"])
                .contains("without specifying DISTANCE_METRIC")
        );
        assert!(
            v(&[
                "FLAT",
                "6",
                "TYPE",
                "INT4",
                "DIM",
                "3",
                "DISTANCE_METRIC",
                "L2"
            ])
            .contains("`TYPE`: Unknown argument")
        );
        assert!(err(&["SCHEMA", "v", "FOO"]).contains("Invalid field type for field `v`"));
        assert!(
            err(&["SCHEMA", "v", "TAG", "v", "NUMERIC"]).contains("Duplicate field in schema - v")
        );
        assert!(err(&["ON", "JSON", "SCHEMA", "v", "TAG"]).starts_with("SEARCH_UNSUPPORTED"));
    }

    fn def() -> Def {
        parse_create(&args(&[
            "SCHEMA",
            "v",
            "VECTOR",
            "FLAT",
            "6",
            "TYPE",
            "FLOAT32",
            "DIM",
            "2",
            "DISTANCE_METRIC",
            "L2",
            "g",
            "TAG",
            "n",
            "NUMERIC",
            "t",
            "TEXT",
        ]))
        .unwrap()
    }

    fn blob(x: &[f32]) -> Bytes {
        Bytes::from(x.iter().flat_map(|f| f.to_le_bytes()).collect::<Vec<u8>>())
    }

    #[test]
    fn queries_parse_with_filters_and_parameters() {
        let d = def();
        let params = vec![
            (Bytes::from_static(b"q"), blob(&[1.0, 0.0])),
            (Bytes::from_static(b"K"), Bytes::from_static(b"3")),
            (Bytes::from_static(b"lo"), Bytes::from_static(b"2")),
        ];
        let cx = Ctx {
            def: &d,
            params: &params,
            dialect: 2,
        };
        let q = parse_query(
            b"(@g:{a|B} -@n:[$lo (4]) | @n:[-inf 0]=>[KNN $K @v $q EF_RUNTIME 50 AS s]",
            &cx,
        )
        .unwrap();
        let k = q.knn.unwrap();
        assert_eq!((k.k, k.field, k.alias.as_ref()), (3, 0, &b"s"[..]));
        assert_eq!(k.query, vec![1.0, 0.0]);
        assert_eq!(
            q.filter,
            Filter::Or(vec![
                Filter::And(vec![
                    Filter::Tag(1, vec![b"a".to_vec(), b"b".to_vec()]),
                    Filter::Not(Box::new(Filter::Num(2, 2.0, false, 4.0, true))),
                ]),
                Filter::Num(2, f64::NEG_INFINITY, false, 0.0, false),
            ])
        );
        let e = |q: &str, dialect: u32| match parse_query(
            q.as_bytes(),
            &Ctx {
                def: &d,
                params: &params,
                dialect,
            },
        ) {
            Err(Frame::Error(e)) => String::from_utf8_lossy(&e).into_owned(),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            e("*=>[KNN 3 @v $q AS s]", 1),
            "SEARCH_SYNTAX Syntax error at offset 1 near >["
        );
        assert_eq!(
            e("*=>[KNN 3 @v $x AS s]", 2),
            "SEARCH_PARAM_NOT_FOUND Parameter not found `x`"
        );
        assert_eq!(
            e("*=>[KNN 3 @zz $q AS s]", 2),
            "SEARCH_SYNTAX Unknown field at offset 10 near zz"
        );
        assert_eq!(
            e("*=>[KNN 3 @g $q AS s]", 2),
            "SEARCH_SYNTAX Expected a VECTOR field at offset 10 near g"
        );
        assert_eq!(
            e("*=>[KNN -1 @v $q AS s]", 2),
            "SEARCH_SYNTAX Syntax error at offset 8 near -1"
        );
        assert!(e("hello=>[KNN 3 @v $q]", 2).starts_with("SEARCH_UNSUPPORTED"));
        let short = vec![(Bytes::from_static(b"q"), blob(&[1.0]))];
        let m = match parse_query(
            b"*=>[KNN 3 @v $q]",
            &Ctx {
                def: &d,
                params: &short,
                dialect: 2,
            },
        ) {
            Err(Frame::Error(e)) => String::from_utf8_lossy(&e).into_owned(),
            other => panic!("{other:?}"),
        };
        assert!(
            m.contains("query vector blob size (4) does not match index's expected size (8)"),
            "{m}"
        );
        let q = parse_query(b"*=>[KNN 2 @v $q]", &cx).unwrap();
        assert_eq!(q.knn.unwrap().alias.as_ref(), b"__v_score");
    }

    #[test]
    fn distances_match_redis() {
        let q = [0.31, 0.2, 0.5].map(|x: f32| f64::from(x));
        let a = [0.3, 0.1, 0.7].map(|x: f32| f64::from(x));
        // Redis's own float order differs in the last bits (0.0299255251884).
        assert!((distance(Metric::Cosine, Elem::F32, &q, &a) - 0.029_925_525_188_4).abs() < 1e-6);
        assert_eq!(
            fmt_g12(distance(Metric::Ip, Elem::F32, &q, &a)),
            "0.537000000477"
        );
        assert_eq!(
            distance(Metric::L2, Elem::F32, &[0.0, 0.0], &[3.0, 4.0]),
            25.0
        );
        assert!(distance(Metric::Cosine, Elem::F32, &q, &[0.0, 0.0, 0.0]).is_nan());
    }

    #[test]
    fn documents_pass_filters_and_fail_indexing_as_redis() {
        let d = def();
        let raw = vec![
            Some(blob(&[1.0, 0.0])),
            Some(Bytes::from_static(b"x, Y ,z")),
            Some(Bytes::from_static(b"3")),
            None,
        ];
        assert!(index_error(&d, &raw).is_none());
        let doc = Doc::new(&d, raw);
        assert!(doc.passes(&d, &Filter::Tag(1, vec![b"y".to_vec()])));
        assert!(!doc.passes(&d, &Filter::Tag(1, vec![b"w".to_vec()])));
        assert!(doc.passes(&d, &Filter::Num(2, 3.0, false, 3.0, false)));
        assert!(!doc.passes(&d, &Filter::Num(2, 3.0, true, 9.0, false)));
        let bad = vec![Some(blob(&[1.0])), None, None, None];
        assert!(index_error(&d, &bad).unwrap().starts_with("SEARCH_VECTOR_BLOB_SIZE_MISMATCH Could not add vector with blob size 4 (expected size 8)"));
        let bad = vec![None, None, Some(Bytes::from_static(b"nope")), None];
        assert_eq!(
            index_error(&d, &bad).unwrap(),
            "SEARCH_NUMERIC_VALUE_INVALID Invalid numeric value: 'nope'"
        );
    }

    #[test]
    fn search_options_parse() {
        let o = parse_opts(&args(&[
            "PARAMS",
            "2",
            "q",
            "x",
            "SORTBY",
            "@s",
            "DESC",
            "RETURN",
            "3",
            "a",
            "AS",
            "b",
            "LIMIT",
            "1",
            "5",
            "DIALECT",
            "2",
            "NOCONTENT",
        ]))
        .unwrap();
        assert_eq!(o.params.len(), 1);
        assert_eq!(o.sortby, Some((Bytes::from_static(b"s"), false)));
        assert_eq!(
            o.ret.unwrap(),
            vec![(Bytes::from_static(b"a"), Bytes::from_static(b"b"))]
        );
        assert_eq!((o.offset, o.num, o.dialect, o.nocontent), (1, 5, 2, true));
        assert!(
            matches!(parse_opts(&args(&["PARAMS", "3", "q", "x", "y"])), Err(Frame::Error(e)) if e.starts_with(b"SEARCH_ADD_ARGS"))
        );
    }

    fn parse_err(q: &[u8]) -> Option<String> {
        let d = def();
        let params = vec![(Bytes::from_static(b"q"), blob(&[1.0, 0.0]))];
        let cx = Ctx {
            def: &d,
            params: &params,
            dialect: 2,
        };
        match parse_query(q, &cx) {
            Ok(_) => None,
            Err(Frame::Error(e)) => Some(String::from_utf8_lossy(&e).into_owned()),
            Err(other) => panic!("{other:?}"),
        }
    }

    #[test]
    fn nesting_and_length_are_bounded() {
        let nested = |n: usize| format!("{}*{}", "(".repeat(n), ")".repeat(n));
        for n in [1, 63, MAX_QUERY_DEPTH] {
            assert_eq!(parse_err(nested(n).as_bytes()), None, "depth {n}");
            let q = format!("{}=>[KNN 2 @v $q]", nested(n));
            assert_eq!(parse_err(q.as_bytes()), None, "depth {n} with KNN");
        }
        for n in [MAX_QUERY_DEPTH + 1, 65, 20_000] {
            let e = parse_err(nested(n).as_bytes()).unwrap();
            assert!(
                e.starts_with("SEARCH_QUERY_BAD Query is nested too deeply"),
                "{n}: {e}"
            );
        }
        // `-` chains count too, alone and mixed with parentheses.
        assert_eq!(parse_err(format!("{}*", "-".repeat(64)).as_bytes()), None);
        assert!(
            parse_err(format!("{}*", "-".repeat(65)).as_bytes())
                .unwrap()
                .contains("nested too deeply")
        );
        assert!(
            parse_err(format!("{}*", "-(".repeat(40)).as_bytes())
                .unwrap()
                .contains("nested too deeply")
        );
        assert!(
            parse_err(format!("{}*", "-".repeat(70_000)).as_bytes())
                .unwrap()
                .contains("too long")
        );
        // A long query, however shallow, is refused before parsing.
        let wide = vec![b'*'; 1 << 20];
        assert!(
            parse_err(&wide)
                .unwrap()
                .starts_with("SEARCH_QUERY_BAD Query is too long: 1048576 bytes")
        );
        let at_limit = format!("@g:{{{}}}", "a|".repeat((MAX_QUERY_BYTES - 6) / 2));
        assert!(at_limit.len() <= MAX_QUERY_BYTES);
        assert_eq!(parse_err(at_limit.as_bytes()), None);
    }

    /// Random query texts over the language's characters never panic and
    /// never recurse past the cap (a small xorshift, no dependency).
    #[test]
    fn random_queries_never_panic() {
        const ALPHABET: &[u8] = b"()-|*@gnvt:{}[]$q (!=>KNN0123456789\\.,xyz\"'";
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..20_000 {
            let len = usize::try_from(next() % 300).unwrap_or(0);
            let q: Vec<u8> = (0..len)
                .map(|_| ALPHABET[usize::try_from(next() % ALPHABET.len() as u64).unwrap_or(0)])
                .collect();
            let _ = parse_err(&q);
        }
        // Deep random nesting: refused or parsed, never a crash.
        for _ in 0..200 {
            let n = usize::try_from(next() % 5_000).unwrap_or(0);
            let q: Vec<u8> = (0..n)
                .map(|_| if next() % 2 == 0 { b'(' } else { b'-' })
                .collect();
            let _ = parse_err(&q);
        }
    }
}
