//! Full-text terms of `FT.SEARCH` on databases stored on the engine
//! (SE1066): `sprig-redis-engine` scans the index's hashes as it does for
//! `KNN`; the words, the query language and the scores come from here
//! (`sprig_redis_engine::db::TextHost`), as that crate keeps no word rules.
//!
//! - **Query language:** Redis Search's, as `sprig_search::ft_query` reads
//!   it (intersections, `|`, `-`, `~`, `"phrases"`, `prefix*`,
//!   `%fuzzy%`, `@f:`, `@f|g:`, tags and numeric ranges beside the words).
//! - **Words:** lowercased, English stop words (Redis's default list, the
//!   same 33 words), English Snowball stems; `NOSTEM`, `LANGUAGE` and
//!   `WEIGHT` aren't kept by the engine's definitions, so every `TEXT`
//!   field is stemmed English and weighs 1.
//! - **Scores:** BM25 (`k1` 1.2, `b` 0.75) with the statistics of the
//!   documents the scan read: document count, each query word's document
//!   frequency, the average length of the `TEXT` fields.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use sprig_redis_engine::db::{TextField, TextFilter, TextHost, TextKind};
use sprig_search::def::{FieldDef, FieldKind, Flavor, IndexDef, Model, Source};
use sprig_search::eval::{self, Compiled, DocValues};
use sprig_search::ft_query::{self, FtContext};
use sprig_search::innodb::{Analyzer, Fold, Node, Parser, Rules, Tok, UNINDEXED};
use sprig_search::schema::Val;

/// The term every stop word folds to.
const STOP: &str = "\u{1}";

/// Redis Search's English words: Tantivy's English analyzer (Lucene's stop
/// words, Redis's default list too, and the Snowball stemmer).
struct RedisFold(sprig_search::analyze::Analyzer);

impl std::fmt::Debug for RedisFold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RedisFold")
    }
}

impl Fold for RedisFold {
    fn term(&self, word: &str) -> String {
        if word == STOP {
            return STOP.to_owned();
        }
        self.0
            .index_tokens(word)
            .into_iter()
            .next()
            .map_or_else(|| STOP.to_owned(), |t| t.text)
    }
}

fn analyzer() -> Result<Analyzer, String> {
    let en = sprig_search::analyze::builtin("english").map_err(|e| e.message)?;
    Ok(Analyzer::new(
        Rules {
            min: 1,
            max: 255,
            stopwords: vec![STOP.to_owned()],
            parser: Parser::Words,
        },
        Arc::new(RedisFold(en)),
    ))
}

/// The node's host.
#[derive(Debug, Default)]
pub(crate) struct RedisText;

/// One compiled query.
struct Compiledq {
    def: IndexDef,
    /// Each field of `def`: its place in the raw values.
    at: Vec<usize>,
    /// The raw places of the `TEXT` fields.
    texts: Vec<usize>,
    an: Analyzer,
    c: Compiled,
    /// The query's positive words (`true`: a prefix).
    words: Vec<(String, bool)>,
    n: AtomicU64,
    len: AtomicU64,
    df: Mutex<Vec<u64>>,
    /// Required phrases, as lowercased words: Redis matches a phrase's
    /// words exactly (no stems).
    phrases: Vec<Vec<String>>,
}

fn lower_words(t: &str) -> Vec<String> {
    sprig_search::innodb::word_spans(t)
        .into_iter()
        .map(|(a, b)| t[a..b].to_lowercase())
        .collect()
}

/// The phrases every match must hold (top level and `must` clauses).
fn required_phrases(q: &sprig_search::query::SearchQuery, out: &mut Vec<Vec<String>>) {
    use sprig_search::query::SearchQuery as Q;
    match q {
        Q::Phrase { text, .. } => out.push(lower_words(text)),
        Q::Bool { must, filter, .. } => {
            for c in must.iter().chain(filter) {
                required_phrases(c, out);
            }
        }
        Q::Boost(q, _) => required_phrases(q, out),
        _ => {}
    }
}

struct Raw<'a> {
    q: &'a Compiledq,
    raw: &'a [Option<Bytes>],
}

impl DocValues for Raw<'_> {
    fn values(&self, f: &FieldDef) -> Vec<Val> {
        let Some(j) = self.q.def.fields.iter().position(|x| x.name == f.name) else {
            return Vec::new();
        };
        let Some(Some(v)) = self.raw.get(self.q.at[j]) else {
            return Vec::new();
        };
        let s = String::from_utf8_lossy(v).into_owned();
        match f.kind {
            FieldKind::Number => s
                .trim()
                .parse::<f64>()
                .map_or_else(|_| Vec::new(), |x| vec![Val::Float(x)]),
            _ => vec![Val::Str(s)],
        }
    }
}

impl Compiledq {
    /// The `TEXT` fields' terms of a document.
    fn terms(&self, raw: &[Option<Bytes>]) -> Vec<Tok> {
        let mut out = Vec::new();
        for &i in &self.texts {
            if let Some(Some(v)) = raw.get(i) {
                self.an.tokens(&String::from_utf8_lossy(v), 0, &mut out);
            }
        }
        out.retain(|t| !t.term.starts_with(UNINDEXED));
        out
    }

    fn counts(&self, toks: &[Tok]) -> Vec<u32> {
        self.words
            .iter()
            .map(|(w, prefix)| {
                let n = toks
                    .iter()
                    .filter(|t| {
                        if *prefix {
                            t.term.starts_with(w.as_str())
                        } else {
                            t.term == *w
                        }
                    })
                    .count();
                u32::try_from(n).unwrap_or(u32::MAX)
            })
            .collect()
    }
}

impl TextFilter for Compiledq {
    fn observe(&self, raw: &[Option<Bytes>]) {
        let toks = self.terms(raw);
        self.n.fetch_add(1, Ordering::Relaxed);
        self.len.fetch_add(toks.len() as u64, Ordering::Relaxed);
        let c = self.counts(&toks);
        let mut df = self.df.lock().unwrap_or_else(PoisonError::into_inner);
        for (d, n) in df.iter_mut().zip(c) {
            if n > 0 {
                *d += 1;
            }
        }
    }

    fn matches(&self, raw: &[Option<Bytes>]) -> Option<Vec<u32>> {
        if !self.c.check(&Raw { q: self, raw }, &self.an) {
            return None;
        }
        if !self.phrases.is_empty() {
            let fields: Vec<Vec<String>> = self
                .texts
                .iter()
                .filter_map(|&i| raw.get(i).and_then(Option::as_ref))
                .map(|v| lower_words(&String::from_utf8_lossy(v)))
                .collect();
            let holds = |p: &Vec<String>| {
                p.is_empty()
                    || fields
                        .iter()
                        .any(|w| w.windows(p.len()).any(|x| x == p.as_slice()))
            };
            if !self.phrases.iter().all(holds) {
                return None;
            }
        }
        let toks = self.terms(raw);
        let mut st = vec![u32::try_from(toks.len()).unwrap_or(u32::MAX)];
        st.extend(self.counts(&toks));
        Some(st)
    }

    #[allow(clippy::cast_precision_loss)]
    fn scores(&self, stats: &[Vec<u32>]) -> Vec<f64> {
        const K1: f64 = 1.2;
        const B: f64 = 0.75;
        let n = self.n.load(Ordering::Relaxed).max(1) as f64;
        let avg = (self.len.load(Ordering::Relaxed) as f64 / n).max(1.0);
        let df = self
            .df
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        stats
            .iter()
            .map(|st| {
                let dl = f64::from(st.first().copied().unwrap_or(0));
                st.iter()
                    .skip(1)
                    .zip(&df)
                    .map(|(&tf, &d)| {
                        if tf == 0 {
                            return 0.0;
                        }
                        let tf = f64::from(tf);
                        let d = d as f64;
                        let idf = (1.0 + (n - d + 0.5) / (d + 0.5)).ln();
                        idf * tf * (K1 + 1.0) / (tf + K1 * (1.0 - B + B * dl / avg))
                    })
                    .sum::<f64>()
            })
            .collect()
    }
}

fn words_of(node: Option<Node>) -> Vec<(String, bool)> {
    let mut out = Vec::new();
    if let Some(Node::Group(ops)) = node {
        for (_, n) in ops {
            if let Node::Word { term, prefix, .. } = n
                && !out.iter().any(|(t, p)| *t == term && *p == prefix)
            {
                out.push((term, prefix));
            }
        }
    }
    out
}

impl TextHost for RedisText {
    fn compile(
        &self,
        query: &str,
        fields: &[TextField],
        params: &[(String, String)],
        dialect: u32,
    ) -> Result<Arc<dyn TextFilter>, String> {
        let mut def = IndexDef::new("ft", "", "", Model::Kv, Flavor::Sql);
        let mut at = Vec::new();
        let mut texts = Vec::new();
        for (i, f) in fields.iter().enumerate() {
            let kind = match &f.kind {
                TextKind::Text => {
                    texts.push(i);
                    FieldKind::Text
                }
                TextKind::Tag { .. } => FieldKind::Keyword,
                TextKind::Numeric => FieldKind::Number,
                TextKind::Other => continue,
            };
            let mut fd = FieldDef::new(&f.name, Source::KvField, kind);
            if let TextKind::Tag {
                sep,
                case_sensitive,
            } = &f.kind
            {
                fd.separator = Some(char::from(*sep).to_string());
                fd.case_sensitive = *case_sensitive;
            }
            def.fields.push(fd);
            at.push(i);
        }
        let an = analyzer()?;
        let stop = |w: &str| {
            let mut t = Vec::new();
            an.tokens(w, 0, &mut t);
            !t.is_empty() && t.iter().all(|x| x.term.starts_with(UNINDEXED))
        };
        let cx = FtContext {
            def: &def,
            dialect,
            infields: Vec::new(),
            slop: 0,
            stopword: &stop,
        };
        let q = ft_query::parse(query, params, &cx)
            .map_err(|e| format!("SEARCH_SYNTAX {}", e.message))?;
        let c = eval::compile(&q, &def, &an, &|f: &FieldDef| f.kind == FieldKind::Text)
            .map_err(|e| format!("SEARCH_UNSUPPORTED {}", e.message))?;
        let words = words_of(c.rank_node());
        let mut phrases = Vec::new();
        required_phrases(&q, &mut phrases);
        let df = Mutex::new(vec![0; words.len()]);
        Ok(Arc::new(Compiledq {
            def,
            at,
            texts,
            an,
            c,
            words,
            n: AtomicU64::new(0),
            len: AtomicU64::new(0),
            df,
            phrases,
        }))
    }
}
