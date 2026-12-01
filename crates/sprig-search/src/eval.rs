//! A search query ([`SearchQuery`]) over an index of `InnoDB`'s kind
//! ([`crate::innodb`]): the apply-time full-text indexes of the storage
//! engine, which hold each document's words as one run (every indexed
//! field after the previous one) and serve SQL `MATCH` (SE1060).
//!
//! ```text
//! compile(query, the index's fields, its analyzer):
//!   text clauses on indexed fields  -> candidates from the postings
//!   anything else (another field, fuzzy, wildcard, ranges, exists, ...)
//!                                   -> checked on the document
//! candidates(postings): the documents that can match (None: every one)
//! exact(): the candidates are the answer (no document needs a check)
//! rank_node(): the query's positive words, as one natural-language group:
//!   a hit scores what MATCH (the index's fields) AGAINST ('<words>') gives
//! check(document): the whole query on the document's values
//! ```
//!
//! Words are the index's ([`Analyzer`]): a query word that isn't indexed
//! (too short, too long, a stop word) is left out, as `InnoDB` leaves it
//! out of `MATCH`. Fuzzy and wildcard terms compare the lowercased words of
//! a field's text. Regular expressions aren't served (39823).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Bound;

use sprig_common::{Result, SprigCode, SprigError};

use crate::def::{FieldDef, FieldKind, IndexDef};
use crate::innodb::{self, Analyzer, DocId, Node, Op, Postings, Prefixed, Tok, UNINDEXED};
use crate::query::{Lit, SearchQuery};
use crate::schema::{Key, Val};
use crate::search::Bucket;

/// A document's values, field by field (a row's columns, a document's
/// paths).
pub trait DocValues {
    /// The values of `field` (several for arrays and split keywords;
    /// none for a missing value).
    fn values(&self, field: &FieldDef) -> Vec<Val>;
    /// The document's key (`Keys` clauses).
    fn key(&self) -> Option<&Key> {
        None
    }
}

/// A compiled query.
#[derive(Debug, Clone)]
pub struct Compiled {
    q: Q,
    /// The query's positive words, for ranking.
    rank: Vec<(Op, Node)>,
    /// Documents named by `Keys` clauses (all of them must hold).
    keys: Option<HashSet<Key>>,
}

/// A field as a clause names it.
#[derive(Debug, Clone)]
struct F {
    def: FieldDef,
    /// Its words are in the index.
    indexed: bool,
}

/// A compiled clause.
#[derive(Debug, Clone)]
enum Q {
    All,
    /// Words in fields: any of them, or all.
    Words {
        fields: Vec<F>,
        /// The fields are every field the index holds: no check needed.
        whole: bool,
        /// The query's indexed terms.
        terms: Vec<String>,
        /// The lowercased words (fuzzy).
        raw: Vec<String>,
        all: bool,
        fuzzy: Option<u8>,
    },
    Phrase {
        fields: Vec<F>,
        terms: Vec<String>,
        slop: u32,
    },
    Prefix {
        fields: Vec<F>,
        whole: bool,
        term: String,
    },
    Wildcard {
        fields: Vec<F>,
        pattern: String,
    },
    Exists(F),
    Range {
        field: F,
        lo: Bound<Lit>,
        hi: Bound<Lit>,
    },
    Equals {
        field: F,
        value: Lit,
    },
    Bool {
        must: Vec<Q>,
        should: Vec<Q>,
        must_not: Vec<Q>,
        filter: Vec<Q>,
        min_should: usize,
    },
    Keys(HashSet<Key>),
}

fn unknown_field(name: &str) -> SprigError {
    SprigError::new(
        SprigCode::SearchFieldType,
        format!("'{name}' is not a field of this search index"),
    )
}

fn unsupported(what: &str) -> SprigError {
    SprigError::new(
        SprigCode::SearchUnsupported,
        format!("{what} isn't served by search indexes on the storage engine yet"),
    )
}

struct Cx<'a> {
    def: &'a IndexDef,
    an: &'a Analyzer,
    in_index: &'a dyn Fn(&FieldDef) -> bool,
}

impl Cx<'_> {
    /// Whether `fields` are every field whose words the index holds (the
    /// index runs them together, so fewer need a check).
    fn whole(&self, fields: &[F]) -> bool {
        // A dynamic index runs every string together: a path is never all
        // of it.
        !self.def.dynamic
            && all_indexed(fields)
            && self
                .def
                .fields
                .iter()
                .filter(|f| (self.in_index)(f))
                .all(|f| fields.iter().any(|x| x.def.name == f.name))
    }

    fn field(&self, name: &str) -> Result<F> {
        let found = self
            .def
            .fields
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(name));
        // A dynamic index (`dynamic: true`, `$**`) holds every string: any
        // path is a text field of it.
        let def = match found {
            Some(f) => f,
            None if self.def.dynamic => {
                let f = FieldDef::new(name, crate::def::Source::Path, FieldKind::Text);
                return Ok(F {
                    indexed: (self.in_index)(&f),
                    def: f,
                });
            }
            None => return Err(unknown_field(name)),
        };
        Ok(F {
            indexed: (self.in_index)(def),
            def: def.clone(),
        })
    }

    /// The fields of a text clause: those named, or the index's text
    /// fields.
    fn text_fields(&self, names: &[String]) -> Result<Vec<F>> {
        if names.is_empty() {
            return Ok(self
                .def
                .fields
                .iter()
                .filter(|f| f.kind.is_text())
                .map(|f| F {
                    indexed: (self.in_index)(f),
                    def: f.clone(),
                })
                .collect());
        }
        let mut out: Vec<F> = Vec::with_capacity(names.len());
        for n in names {
            // `*` in Atlas paths: every text field.
            if n == "*" || n == "$**" {
                return self.text_fields(&[]);
            }
            let f = self.field(n)?;
            if !out.iter().any(|x| x.def.name == f.def.name) {
                out.push(f);
            }
        }
        Ok(out)
    }

    fn terms(&self, text: &str) -> Vec<String> {
        let mut toks = Vec::new();
        self.an.tokens(text, 0, &mut toks);
        toks.into_iter()
            .map(|t| t.term)
            .filter(|t| !t.starts_with(UNINDEXED))
            .collect()
    }

    fn compile(&self, q: &SearchQuery, rank: &mut Vec<(Op, Node)>, scored: bool) -> Result<Q> {
        Ok(match q {
            SearchQuery::All => Q::All,
            SearchQuery::Match {
                fields,
                text,
                all,
                fuzzy,
            } => {
                let fields = self.text_fields(fields)?;
                let terms = self.terms(text);
                if scored && fuzzy.is_none() {
                    for t in &terms {
                        rank.push((Op::Opt, word(t, false)));
                    }
                }
                Q::Words {
                    whole: self.whole(&fields),
                    fields,
                    raw: innodb::word_spans(text)
                        .into_iter()
                        .map(|(s, e)| text[s..e].to_lowercase())
                        .collect(),
                    terms,
                    all: *all,
                    fuzzy: *fuzzy,
                }
            }
            SearchQuery::Phrase { fields, text, slop } => {
                let fields = self.text_fields(fields)?;
                let terms = self.terms(text);
                if scored {
                    for t in &terms {
                        rank.push((Op::Opt, word(t, false)));
                    }
                }
                Q::Phrase {
                    fields,
                    terms,
                    slop: *slop,
                }
            }
            SearchQuery::Prefix { fields, text } => {
                let fields = self.text_fields(fields)?;
                let term = self.an.prefix_term(text.trim());
                if scored && !term.is_empty() {
                    rank.push((Op::Opt, word(&term, true)));
                }
                Q::Prefix {
                    whole: self.whole(&fields),
                    fields,
                    term,
                }
            }
            SearchQuery::Wildcard { fields, pattern } => Q::Wildcard {
                fields: self.text_fields(fields)?,
                pattern: pattern.to_lowercase(),
            },
            SearchQuery::Regex { .. } => return Err(unsupported("A regex search")),
            SearchQuery::Exists(f) => Q::Exists(self.field(f)?),
            SearchQuery::Range { field, lo, hi } => Q::Range {
                field: self.field(field)?,
                lo: lo.clone(),
                hi: hi.clone(),
            },
            SearchQuery::Equals { field, value } => Q::Equals {
                field: self.field(field)?,
                value: value.clone(),
            },
            SearchQuery::Bool {
                must,
                should,
                must_not,
                filter,
                min_should,
            } => {
                let mut c = |v: &[SearchQuery], scored: bool| -> Result<Vec<Q>> {
                    v.iter().map(|x| self.compile(x, rank, scored)).collect()
                };
                Q::Bool {
                    must: c(must, scored)?,
                    should: c(should, scored)?,
                    must_not: c(must_not, false)?,
                    filter: c(filter, false)?,
                    min_should: *min_should,
                }
            }
            SearchQuery::Boost(q, _) => self.compile(q, rank, scored)?,
            SearchQuery::Keys(k) => Q::Keys(k.iter().cloned().collect()),
        })
    }
}

fn word(term: &str, prefix: bool) -> Node {
    Node::Word {
        term: term.to_owned(),
        prefix,
        indexed: true,
    }
}

/// Compiles `q` for index `def`, whose words `an` makes; `in_index` tells
/// the fields whose words the index holds.
///
/// # Errors
/// 39828 for a field the index doesn't have; 39823 for what the engine's
/// indexes don't serve (regular expressions).
pub fn compile(
    q: &SearchQuery,
    def: &IndexDef,
    an: &Analyzer,
    in_index: &dyn Fn(&FieldDef) -> bool,
) -> Result<Compiled> {
    let cx = Cx { def, an, in_index };
    let mut rank = Vec::new();
    let q = cx.compile(q, &mut rank, true)?;
    let mut keys = None;
    collect_keys(&q, &mut keys);
    Ok(Compiled { q, rank, keys })
}

/// The `Keys` sets every match must be in (top-level `must` / `filter`).
fn collect_keys(q: &Q, out: &mut Option<HashSet<Key>>) {
    match q {
        Q::Keys(k) => {
            *out = Some(match out.take() {
                None => k.clone(),
                Some(have) => have.intersection(k).cloned().collect(),
            });
        }
        Q::Bool { must, filter, .. } => {
            for c in must.iter().chain(filter) {
                collect_keys(c, out);
            }
        }
        _ => {}
    }
}

/// Sorted, deduplicated documents.
type Docs = Vec<DocId>;

fn sorted(mut v: Vec<DocId>) -> Docs {
    v.sort_unstable();
    v.dedup();
    v
}

fn intersect(a: &Docs, b: &Docs) -> Docs {
    let bs: HashSet<DocId> = b.iter().copied().collect();
    a.iter().copied().filter(|d| bs.contains(d)).collect()
}

fn union(a: &Docs, b: &Docs) -> Docs {
    sorted(a.iter().chain(b).copied().collect())
}

/// Whether every field of a clause has its words in the index.
fn all_indexed(fields: &[F]) -> bool {
    !fields.is_empty() && fields.iter().all(|f| f.indexed)
}

impl Compiled {
    /// The query's positive words as one natural-language group (`None`:
    /// it has none: every hit scores the same).
    #[must_use]
    pub fn rank_node(&self) -> Option<Node> {
        (!self.rank.is_empty()).then(|| Node::Group(self.rank.clone()))
    }

    /// The documents named by `Keys` clauses, when there are some: every
    /// match is one of them.
    #[must_use]
    pub fn keys(&self) -> Option<&HashSet<Key>> {
        self.keys.as_ref()
    }

    /// The documents of `p` that can match (`None`: every document).
    #[must_use]
    pub fn candidates(&self, p: &dyn Postings) -> Option<Docs> {
        cands(&self.q, p)
    }

    /// Whether the candidates are exactly the matches (no document needs
    /// [`Compiled::check`]; `Keys` aside).
    #[must_use]
    pub fn exact(&self) -> bool {
        exact(&self.q)
    }

    /// Whether `doc` matches the whole query.
    #[must_use]
    pub fn check(&self, doc: &dyn DocValues, an: &Analyzer) -> bool {
        check(&self.q, doc, an)
    }
}

fn cands(q: &Q, p: &dyn Postings) -> Option<Docs> {
    match q {
        Q::Words {
            fields,
            terms,
            all,
            fuzzy: None,
            ..
        } if all_indexed(fields) => {
            if terms.is_empty() {
                return Some(Vec::new());
            }
            let mut acc: Option<Docs> = None;
            for t in terms {
                let d = sorted(p.docs(t).into_iter().map(|x| x.0).collect());
                acc = Some(match acc {
                    None => d,
                    Some(a) if *all => intersect(&a, &d),
                    Some(a) => union(&a, &d),
                });
            }
            acc
        }
        Q::Phrase { fields, terms, .. } if all_indexed(fields) => {
            if terms.is_empty() {
                return Some(Vec::new());
            }
            let mut acc: Option<Docs> = None;
            for t in terms {
                let d = sorted(p.docs(t).into_iter().map(|x| x.0).collect());
                acc = Some(match acc {
                    None => d,
                    Some(a) => intersect(&a, &d),
                });
            }
            acc
        }
        Q::Prefix { fields, term, .. } if all_indexed(fields) => {
            if term.is_empty() {
                return Some(Vec::new());
            }
            let Prefixed { docs, .. } = p.prefix_docs(term);
            Some(sorted(docs.into_iter().map(|x| x.0).collect()))
        }
        Q::Bool {
            must,
            should,
            filter,
            min_should,
            ..
        } => {
            let mut acc: Option<Docs> = None;
            for c in must.iter().chain(filter) {
                if let Some(d) = cands(c, p) {
                    acc = Some(match acc {
                        None => d,
                        Some(a) => intersect(&a, &d),
                    });
                }
            }
            if must.len() + filter.len() > 0 {
                return acc;
            }
            if should.is_empty() || *min_should > should.len() {
                // An empty group, or more `should` clauses wanted than it has.
                return Some(Vec::new());
            }
            // Some `should` must match: the union, when each is known.
            let mut u: Docs = Vec::new();
            for c in should {
                u = union(&u, &cands(c, p)?);
            }
            Some(u)
        }
        _ => None,
    }
}

/// `Keys` clauses count as exact: the caller keeps the hits of
/// [`Compiled::keys`] (they only come in `must` / `filter`).
fn exact(q: &Q) -> bool {
    match q {
        Q::All | Q::Keys(_) => true,
        Q::Words {
            whole, fuzzy: None, ..
        }
        | Q::Prefix { whole, .. } => *whole,
        Q::Bool {
            must,
            should,
            must_not,
            filter,
            min_should,
        } => {
            let required = must.len() + filter.len() > 0;
            must_not.is_empty()
                && must.iter().chain(filter).all(exact)
                && if required {
                    // With a `must`, `should` clauses only score, unless
                    // some are required too (checked on the document).
                    should.is_empty() || *min_should == 0
                } else {
                    *min_should <= 1 && should.iter().all(exact)
                }
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Checks on a document.

/// The terms of `text` with their positions.
fn toks(an: &Analyzer, text: &str) -> Vec<Tok> {
    let mut out = Vec::new();
    an.tokens(text, 0, &mut out);
    out
}

fn texts(doc: &dyn DocValues, f: &FieldDef) -> Vec<String> {
    doc.values(f)
        .into_iter()
        .filter_map(|v| match v {
            Val::Str(s) | Val::Json(serde_json::Value::String(s)) => Some(s),
            Val::Bytes(b) => Some(String::from_utf8_lossy(&b).into_owned()),
            _ => None,
        })
        .collect()
}

fn lower_words(text: &str) -> Vec<String> {
    innodb::word_spans(text)
        .into_iter()
        .map(|(s, e)| text[s..e].to_lowercase())
        .collect()
}

/// Levenshtein distance, bounded: `None` past `max`.
fn within_edits(a: &str, b: &str, max: usize) -> bool {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    if a.len().abs_diff(b.len()) > max {
        return false;
    }
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.iter().enumerate() {
        let mut cur = vec![i + 1; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            let sub = prev[j] + usize::from(ca != cb);
            cur[j + 1] = sub.min(prev[j + 1] + 1).min(cur[j] + 1);
        }
        if cur.iter().min().copied().unwrap_or(0) > max {
            return false;
        }
        prev = cur;
    }
    prev[b.len()] <= max
}

/// `*` any run, `?` one character.
fn glob(p: &[char], s: &[char]) -> bool {
    let (mut pi, mut si) = (0, 0);
    let (mut star, mut mark) = (None, 0);
    while si < s.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == s[si]) {
            pi += 1;
            si += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            pi += 1;
            mark = si;
        } else if let Some(st) = star {
            pi = st + 1;
            mark += 1;
            si = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Whether `terms` occur in order in `t`, with at most `slop` moves.
fn phrase_in(t: &[Tok], terms: &[String], slop: u32) -> bool {
    let at: Vec<Vec<u32>> = terms
        .iter()
        .map(|w| t.iter().filter(|x| &x.term == w).map(|x| x.pos).collect())
        .collect();
    if at.iter().any(Vec::is_empty) {
        return false;
    }
    for &p0 in &at[0] {
        // Each next word as close as possible to where it belongs.
        let mut moves = 0u64;
        let mut ok = true;
        for (i, ps) in at.iter().enumerate().skip(1) {
            let want = i64::from(p0) + i64::try_from(i).unwrap_or(i64::MAX);
            let best = ps
                .iter()
                .map(|&p| (i64::from(p) - want).unsigned_abs())
                .min()
                .unwrap_or(u64::MAX);
            moves = moves.saturating_add(best);
            if moves > u64::from(slop) {
                ok = false;
                break;
            }
        }
        if ok {
            return true;
        }
    }
    false
}

#[allow(clippy::cast_precision_loss)]
fn num_of(v: &Val) -> Option<f64> {
    match v {
        Val::Int(i) => Some(*i as f64),
        Val::UInt(u) => Some(*u as f64),
        Val::Float(f) => Some(*f),
        Val::Bool(b) => Some(f64::from(u8::from(*b))),
        Val::Str(s) => s.trim().parse().ok(),
        Val::Json(j) => j.as_f64(),
        _ => None,
    }
}

/// A date's milliseconds since the epoch from `YYYY-MM-DD[ T]HH:MM:SS[.f][Z]`.
#[must_use]
pub fn date_ms(s: &str) -> Option<i64> {
    let s = s.trim().trim_end_matches('Z');
    let (d, t) = match s.find(['T', ' ']) {
        Some(i) => (&s[..i], &s[i + 1..]),
        None => (s, ""),
    };
    let mut dp = d.split('-');
    let y: i64 = dp.next()?.parse().ok()?;
    let m: i64 = dp.next()?.parse().ok()?;
    let day: i64 = dp.next()?.parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&day) {
        return None;
    }
    let (mut hh, mut mm, mut ss, mut ms) = (0i64, 0i64, 0i64, 0i64);
    if !t.is_empty() {
        let (hms, frac) = t.split_once('.').unwrap_or((t, ""));
        let mut tp = hms.split(':');
        hh = tp.next()?.parse().ok()?;
        mm = tp.next().unwrap_or("0").parse().ok()?;
        ss = tp.next().unwrap_or("0").parse().ok()?;
        let f: String = frac
            .chars()
            .take_while(char::is_ascii_digit)
            .take(3)
            .collect();
        if !f.is_empty() {
            ms = format!("{f:0<3}").parse().ok()?;
        }
    }
    // Days from the civil date (Howard Hinnant's algorithm).
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 24 + hh) * 60 + mm) * 60_000 + ss * 1000 + ms)
}

/// `v` compared with `lit`: `None` when they don't compare.
#[allow(clippy::cast_possible_truncation)]
fn cmp_lit(f: &FieldDef, v: &Val, lit: &Lit) -> Option<std::cmp::Ordering> {
    match lit {
        Lit::Num(n) => num_of(v)?.partial_cmp(n),
        Lit::DateMs(ms) => {
            let x = match v {
                Val::Str(s) | Val::Json(serde_json::Value::String(s)) => date_ms(s)?,
                other => num_of(other)? as i64,
            };
            Some(x.cmp(ms))
        }
        Lit::Bool(b) => {
            let x = match v {
                Val::Bool(x) | Val::Json(serde_json::Value::Bool(x)) => *x,
                other => num_of(other)? != 0.0,
            };
            Some(x.cmp(b))
        }
        Lit::Str(s) => {
            let x = match v {
                Val::Str(x) | Val::Json(serde_json::Value::String(x)) => x.clone(),
                Val::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                Val::Int(i) => i.to_string(),
                Val::UInt(u) => u.to_string(),
                _ => return None,
            };
            Some(f.tag_case(&x).cmp(&f.tag_case(s)))
        }
    }
}

/// The values of a keyword field as it indexes them (split, cased).
fn field_values(doc: &dyn DocValues, f: &FieldDef) -> Vec<Val> {
    let vals = doc.values(f);
    if f.separator.is_none() {
        return vals;
    }
    let mut out = Vec::new();
    for v in vals {
        match v {
            Val::Str(s) => out.extend(f.split_value(&s).into_iter().map(Val::Str)),
            other => out.push(other),
        }
    }
    out
}

fn in_range(f: &FieldDef, v: &Val, lo: &Bound<Lit>, hi: &Bound<Lit>) -> bool {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let lo_ok = match lo {
        Bound::Unbounded => true,
        Bound::Included(l) => matches!(cmp_lit(f, v, l), Some(Greater | Equal)),
        Bound::Excluded(l) => matches!(cmp_lit(f, v, l), Some(Greater)),
    };
    let hi_ok = match hi {
        Bound::Unbounded => true,
        Bound::Included(h) => matches!(cmp_lit(f, v, h), Some(Less | Equal)),
        Bound::Excluded(h) => matches!(cmp_lit(f, v, h), Some(Less)),
    };
    lo_ok && hi_ok
}

fn check(q: &Q, doc: &dyn DocValues, an: &Analyzer) -> bool {
    match q {
        Q::All => true,
        Q::Keys(k) => doc.key().is_some_and(|x| k.contains(x)),
        Q::Words {
            fields,
            terms,
            raw,
            all,
            fuzzy,
            ..
        } => {
            if let Some(d) = fuzzy {
                let words: Vec<String> = fields
                    .iter()
                    .flat_map(|f| texts(doc, &f.def))
                    .flat_map(|t| lower_words(&t))
                    .collect();
                let hit = |w: &String| words.iter().any(|x| within_edits(x, w, usize::from(*d)));
                return if *all {
                    !raw.is_empty() && raw.iter().all(hit)
                } else {
                    raw.iter().any(hit)
                };
            }
            if terms.is_empty() {
                return false;
            }
            let have: HashSet<String> = fields
                .iter()
                .flat_map(|f| texts(doc, &f.def))
                .flat_map(|t| toks(an, &t))
                .map(|t| t.term)
                .collect();
            if *all {
                terms.iter().all(|t| have.contains(t))
            } else {
                terms.iter().any(|t| have.contains(t))
            }
        }
        Q::Phrase {
            fields,
            terms,
            slop,
        } => {
            !terms.is_empty()
                && fields.iter().any(|f| {
                    texts(doc, &f.def)
                        .iter()
                        .any(|t| phrase_in(&toks(an, t), terms, *slop))
                })
        }
        Q::Prefix { fields, term, .. } => {
            !term.is_empty()
                && fields.iter().any(|f| {
                    texts(doc, &f.def).iter().any(|t| {
                        toks(an, t)
                            .iter()
                            .any(|x| !x.term.starts_with(UNINDEXED) && x.term.starts_with(term))
                    })
                })
        }
        Q::Wildcard { fields, pattern } => {
            let p: Vec<char> = pattern.chars().collect();
            fields.iter().any(|f| {
                texts(doc, &f.def).iter().any(|t| {
                    lower_words(t).iter().any(|w| {
                        let s: Vec<char> = w.chars().collect();
                        glob(&p, &s)
                    }) || glob(&p, &t.to_lowercase().chars().collect::<Vec<_>>())
                })
            })
        }
        Q::Exists(f) => doc
            .values(&f.def)
            .iter()
            .any(|v| !matches!(v, Val::Null | Val::Json(serde_json::Value::Null))),
        Q::Range { field, lo, hi } => field_values(doc, &field.def)
            .iter()
            .any(|v| in_range(&field.def, v, lo, hi)),
        Q::Equals { field, value } => field_values(doc, &field.def)
            .iter()
            .any(|v| cmp_lit(&field.def, v, value) == Some(std::cmp::Ordering::Equal)),
        Q::Bool {
            must,
            should,
            must_not,
            filter,
            min_should,
        } => {
            if !must.iter().chain(filter).all(|c| check(c, doc, an)) {
                return false;
            }
            if must_not.iter().any(|c| check(c, doc, an)) {
                return false;
            }
            let need = if must.len() + filter.len() > 0 {
                *min_should
            } else {
                (*min_should).max(1)
            };
            if need == 0 || should.is_empty() {
                return need == 0 || must.len() + filter.len() > 0;
            }
            should.iter().filter(|c| check(c, doc, an)).count() >= need
        }
    }
}

// ---------------------------------------------------------------------------
// Statistics of some documents only, and facets.

/// Postings of `inner` restricted to the documents of `allow`: a caller a
/// row policy binds ranks with statistics of the rows it may see
/// ([`crate::search::Scoring::Matched`]).
pub struct Within<'a> {
    /// The index.
    pub inner: &'a dyn Postings,
    /// The documents counted.
    pub allow: &'a HashSet<DocId>,
}

impl Postings for Within<'_> {
    fn num_docs(&self) -> u64 {
        self.allow.len() as u64
    }

    fn docs(&self, term: &str) -> Vec<(DocId, u32)> {
        self.inner
            .docs(term)
            .into_iter()
            .filter(|(d, _)| self.allow.contains(d))
            .collect()
    }

    fn prefix_docs(&self, prefix: &str) -> Prefixed {
        let p = self.inner.prefix_docs(prefix);
        let docs: Vec<(DocId, u32)> = p
            .docs
            .into_iter()
            .filter(|(d, _)| self.allow.contains(d))
            .collect();
        Prefixed {
            df: docs.len(),
            raw_df: docs.len(),
            docs,
        }
    }

    fn positions(&self, term: &str, docs: &[DocId]) -> HashMap<DocId, Vec<u32>> {
        let keep: Vec<DocId> = docs
            .iter()
            .copied()
            .filter(|d| self.allow.contains(d))
            .collect();
        self.inner.positions(term, &keep)
    }
}

/// A facet's buckets over some documents' values of `f`: a keyword
/// field's values, most frequent first, the first `n`; a number field's
/// counts per `[bounds[i], bounds[i + 1])`, as the copies count them.
///
/// # Errors
/// 39828 when `f` isn't a facet of that kind.
pub fn facet<'a>(
    f: &FieldDef,
    n: usize,
    bounds: Option<&[f64]>,
    values: impl Iterator<Item = &'a [Val]>,
) -> Result<Vec<Bucket>> {
    let fits = if bounds.is_some() {
        f.kind == FieldKind::Number
    } else {
        f.kind == FieldKind::Keyword
    };
    if !fits {
        return Err(SprigError::new(
            SprigCode::SearchFieldType,
            format!("'{}' is not a facet field of this index", f.name),
        ));
    }
    if let Some(b) = bounds {
        let mut counts = vec![0u64; b.len().saturating_sub(1)];
        for vs in values {
            for v in vs {
                if let Some(x) = num_of(v)
                    && let Some(i) = b.windows(2).position(|w| x >= w[0] && x < w[1])
                {
                    counts[i] += 1;
                }
            }
        }
        return Ok(b
            .iter()
            .zip(counts)
            .map(|(lo, count)| Bucket {
                value: serde_json::json!(lo),
                count,
            })
            .collect());
    }
    let mut counts: HashMap<String, u64> = HashMap::new();
    for vs in values {
        let mut seen: BTreeSet<String> = BTreeSet::new();
        for v in vs {
            let s = match v {
                Val::Str(s) | Val::Json(serde_json::Value::String(s)) => f.split_value(s),
                Val::Int(i) => vec![i.to_string()],
                Val::UInt(u) => vec![u.to_string()],
                Val::Bool(b) => vec![b.to_string()],
                _ => Vec::new(),
            };
            seen.extend(s);
        }
        for s in seen {
            *counts.entry(s).or_default() += 1;
        }
    }
    let mut v: Vec<(String, u64)> = counts.into_iter().collect();
    v.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    v.truncate(n);
    Ok(v.into_iter()
        .map(|(value, count)| Bucket {
            value: serde_json::Value::String(value),
            count,
        })
        .collect())
}

#[cfg(test)]
mod tests;
