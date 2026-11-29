//! Hybrid search: `SPRIG_HYBRID(MATCH (cols) AGAINST (text),
//! VEC_DISTANCE_*(col, query) [, options])`, which ranks a table's rows by
//! fusing a full-text list with a vector list.
//!
//! ```text
//! SELECT id, SPRIG_HYBRID(MATCH (title, body) AGAINST ('red shoe'),
//!                         VEC_DISTANCE_COSINE(embedding, VEC_FromText('[...]')),
//!                         '{"fusion": "rrf", "candidates": 100}') AS score
//!   FROM product WHERE category = 'shoes'
//!  ORDER BY score DESC LIMIT 10
//! ```
//!
//! The planner serves it (the call means nothing for a row on its own): both
//! lists are taken at the statement's view over the rows the table's
//! conditions keep, each its first `candidates` (text: score above 0, best
//! first; vector: exact distance, nearest first; ties by primary key), then
//! [`fuse`] scores every row of either list. Elsewhere the call is refused.
//!
//! Options are a JSON object: `fusion` (`"rrf"`, the default, or
//! `"score"`), `vector_weight` and `text_weight` (default 1), `candidates`
//! (per list, default 100, at most 10,000), `rrf_k` (default 60) and
//! `exact` (`true` reads every row for the vector list).

use std::collections::HashMap;
use std::sync::Arc;

use sprig_engine::row::Value;

use crate::error::{Result, SqlError};
use crate::expr::{Env, Expr, Node};
use crate::types::ExprType;

use super::json::{J, parse};
use super::vecsearch::VecMetric;

/// The function's name.
pub(crate) const NAME: &str = "SPRIG_HYBRID";

/// What the planner turns a served call into:
/// `SPRIG_HYBRID_SCORE(<fused scores>, primary key columns...)`, the row's
/// fused score by a hash lookup of its key (0 for any other row).
pub(crate) const SCORE_NAME: &str = "SPRIG_HYBRID_SCORE";

/// The largest weight (weights above it would overflow the score).
pub const MAX_WEIGHT: f64 = 1e6;

/// The most candidates per list, and the largest `LIMIT` (with `OFFSET`).
pub const MAX_CANDIDATES: usize = 10_000;

/// Candidates per list when the call gives none.
pub const DEFAULT_CANDIDATES: usize = 100;

/// The reciprocal-rank constant when the call gives none.
pub const DEFAULT_RRF_K: f64 = 60.0;

/// How the two lists' places become one score.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fusion {
    /// Reciprocal rank fusion: `w_v / (k + rank_v) + w_t / (k + rank_t)`.
    Rrf,
    /// The weighted average of the vector score and the sigmoid of the text
    /// score.
    Score,
}

/// One call's options.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HybridOptions {
    /// The fusion.
    pub fusion: Fusion,
    /// The vector list's weight.
    pub vector_weight: f64,
    /// The text list's weight.
    pub text_weight: f64,
    /// Rows per list before fusion.
    pub candidates: usize,
    /// The reciprocal-rank constant.
    pub rrf_k: f64,
    /// The vector list from every row, never from a vector index.
    pub exact: bool,
}

impl Default for HybridOptions {
    fn default() -> Self {
        Self {
            fusion: Fusion::Rrf,
            vector_weight: 1.0,
            text_weight: 1.0,
            candidates: DEFAULT_CANDIDATES,
            rrf_k: DEFAULT_RRF_K,
            exact: false,
        }
    }
}

fn bad(why: &str) -> SqlError {
    SqlError::new(
        1210,
        "HY000",
        format!("Incorrect arguments to SPRIG_HYBRID: {why}"),
    )
}

/// 39738: a list size or `LIMIT` out of range.
#[must_use]
pub fn limit_invalid(what: &str) -> SqlError {
    SqlError::new(
        39738,
        "HY000",
        format!("SPRIG_HYBRID: {what} must be from 1 to {MAX_CANDIDATES}"),
    )
}

fn number(v: &J, key: &str) -> Result<f64> {
    match v {
        J::Num(s) => s
            .parse::<f64>()
            .ok()
            .filter(|x| x.is_finite())
            .ok_or_else(|| bad(&format!("'{key}' is not a number"))),
        _ => Err(bad(&format!("'{key}' is not a number"))),
    }
}

impl HybridOptions {
    /// The options of a call's third argument (a JSON object); `None` is
    /// every default.
    ///
    /// # Errors
    /// 1210 for text that isn't such an object, an unknown key or a bad
    /// value; 39738 for `candidates` out of range.
    pub fn parse(text: Option<&[u8]>) -> Result<Self> {
        let mut o = Self::default();
        let Some(text) = text else {
            return Ok(o);
        };
        let Some(J::Obj(fields)) = parse(text) else {
            return Err(bad("the options are not a JSON object"));
        };
        for (k, v) in &fields {
            match k.as_str() {
                "fusion" => {
                    o.fusion = match v {
                        J::Str(s) if s.eq_ignore_ascii_case("rrf") => Fusion::Rrf,
                        J::Str(s) if s.eq_ignore_ascii_case("score") => Fusion::Score,
                        _ => return Err(bad("'fusion' is \"rrf\" or \"score\"")),
                    }
                }
                "vector_weight" | "text_weight" => {
                    let w = number(v, k)?;
                    if !(0.0..=MAX_WEIGHT).contains(&w) {
                        return Err(bad(&format!("'{k}' is from 0 to 1000000")));
                    }
                    if k == "vector_weight" {
                        o.vector_weight = w;
                    } else {
                        o.text_weight = w;
                    }
                }
                "candidates" => {
                    let n = number(v, k)?;
                    if n.fract() != 0.0 || !(1.0..=MAX_CANDIDATES as f64).contains(&n) {
                        return Err(limit_invalid("'candidates'"));
                    }
                    // In range, whole: exact as an integer.
                    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                    {
                        o.candidates = n as usize;
                    }
                }
                "rrf_k" => {
                    let n = number(v, k)?;
                    if !(0.0..=1e9).contains(&n) {
                        return Err(bad("'rrf_k' is from 0 to 1000000000"));
                    }
                    o.rrf_k = n;
                }
                "exact" => {
                    o.exact = match v {
                        J::Bool(b) => *b,
                        _ => return Err(bad("'exact' is true or false")),
                    }
                }
                other => return Err(bad(&format!("unknown option '{other}'"))),
            }
        }
        if o.vector_weight + o.text_weight <= 0.0 {
            return Err(bad("both weights are 0"));
        }
        Ok(o)
    }
}

/// The vector score of a distance, in 0 to 1 (MongoDB's
/// `vectorSearchScore`): Euclidean `1 / (1 + d)`, cosine `(1 + cos) / 2`.
#[must_use]
pub fn vector_score(metric: VecMetric, d: f64) -> f64 {
    match metric {
        VecMetric::Euclidean => 1.0 / (1.0 + d.max(0.0)),
        VecMetric::Cosine => (1.0 - d / 2.0).clamp(0.0, 1.0),
    }
}

/// The text score normalised to 0 to 1: its sigmoid.
#[must_use]
pub fn text_score(s: f64) -> f64 {
    1.0 / (1.0 + (-s).exp())
}

/// One row of either list.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Place {
    /// Its rank in the text list (from 1) and its text score.
    pub text: Option<(usize, f64)>,
    /// Its rank in the vector list (from 1) and its exact distance.
    pub vector: Option<(usize, f64)>,
}

/// The fused score of a row with places `p`; a list the row isn't in
/// counts 0 for it.
#[must_use]
pub fn fuse(p: &Place, metric: VecMetric, o: &HybridOptions) -> f64 {
    match o.fusion {
        Fusion::Rrf => {
            #[allow(clippy::cast_precision_loss)] // ranks are at most 10,000
            let rr = |rank: usize, w: f64| w / (o.rrf_k + rank as f64);
            p.vector.map_or(0.0, |(r, _)| rr(r, o.vector_weight))
                + p.text.map_or(0.0, |(r, _)| rr(r, o.text_weight))
        }
        Fusion::Score => {
            let v = p
                .vector
                .map_or(0.0, |(_, d)| o.vector_weight * vector_score(metric, d));
            let t = p.text.map_or(0.0, |(_, s)| o.text_weight * text_score(s));
            (v + t) / (o.vector_weight + o.text_weight)
        }
    }
}

/// The refusal of a call the planner didn't serve.
#[must_use]
pub fn unserved() -> SqlError {
    SqlError::unsupported(
        "SPRIG_HYBRID outside ORDER BY SPRIG_HYBRID(MATCH ... AGAINST ..., VEC_DISTANCE_*(column, \
         constant)[, options]) DESC LIMIT n on one table",
    )
}

/// The text a row's primary key values are looked up by: the same for the
/// values the planner read and the values the statement's scan reads.
#[must_use]
pub fn key_text(key: &[Value]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for v in key {
        let _ = write!(out, "{v:?}\u{1f}");
    }
    out
}

const ENTRY_END: char = '\u{1e}';

/// The fused scores as the first argument of `SPRIG_HYBRID_SCORE`: each
/// key's text, then its score's bits in hexadecimal. (A key's text is
/// `Debug` output, which escapes control characters, so the separators
/// can't occur in it.)
#[must_use]
pub fn encode_scores(scores: &[(Vec<Value>, f64)]) -> Vec<u8> {
    use std::fmt::Write as _;
    let mut out = String::new();
    for (k, s) in scores {
        let _ = write!(out, "{}{:016x}{ENTRY_END}", key_text(k), s.to_bits());
    }
    out.into_bytes()
}

fn decode_scores(b: &[u8]) -> Option<HashMap<String, f64>> {
    let text = std::str::from_utf8(b).ok()?;
    let mut map = HashMap::new();
    for entry in text.split(ENTRY_END).filter(|e| !e.is_empty()) {
        let at = entry.len().checked_sub(16)?;
        let (key, bits) = (entry.get(..at)?, entry.get(at..)?);
        map.insert(
            key.to_owned(),
            f64::from_bits(u64::from_str_radix(bits, 16).ok()?),
        );
    }
    Some(map)
}

/// Compiles `SPRIG_HYBRID_SCORE(scores, pk...)`: `args[0]` is the planner's
/// constant ([`encode_scores`]), `nodes` the compiled arguments.
pub(crate) fn build_scores(args: &[Expr], nodes: Vec<Node>, _env: Env<'_>) -> Result<Node> {
    let blob = match args.first() {
        Some(Expr::Typed(t)) => match &t.0 {
            Value::Bytes(b) | Value::Str(b) => b.clone(),
            _ => return Err(SqlError::param_count("sprig_hybrid_score")),
        },
        _ => return Err(SqlError::param_count("sprig_hybrid_score")),
    };
    let map =
        Arc::new(decode_scores(&blob).ok_or_else(|| SqlError::param_count("sprig_hybrid_score"))?);
    let pk: Vec<Node> = nodes.into_iter().skip(1).collect();
    if pk.is_empty() {
        return Err(SqlError::param_count("sprig_hybrid_score"));
    }
    Ok(Node::new(
        ExprType::double(),
        "sprig_hybrid()",
        move |ctx, row| {
            let mut key = Vec::with_capacity(pk.len());
            for n in &pk {
                key.push(n.eval(ctx, row)?);
            }
            Ok(Value::Double(
                map.get(&key_text(&key)).copied().unwrap_or(0.0),
            ))
        },
    ))
}

/// Compiles `SPRIG_HYBRID(match, distance [, options])`: a `DOUBLE` that
/// only the planner's rewrite gives a value.
pub(crate) fn build(nodes: &[Node], _env: Env<'_>) -> Result<Node> {
    if !(2..=3).contains(&nodes.len()) {
        return Err(SqlError::param_count("sprig_hybrid"));
    }
    Ok(Node::new(ExprType::double(), "sprig_hybrid()", |_, _| {
        Err(unserved())
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_parse_and_refuse() {
        assert_eq!(
            HybridOptions::parse(None).unwrap(),
            HybridOptions::default()
        );
        let o = HybridOptions::parse(Some(
            br#"{"fusion":"score","vector_weight":2,"text_weight":0.5,"candidates":40,"rrf_k":10,"exact":true}"#,
        ))
        .unwrap();
        assert_eq!(o.fusion, Fusion::Score);
        assert!((o.vector_weight - 2.0).abs() < 1e-12 && (o.text_weight - 0.5).abs() < 1e-12);
        assert_eq!((o.candidates, o.exact), (40, true));
        assert!((o.rrf_k - 10.0).abs() < 1e-12);
        for (text, code) in [
            (&b"[1]"[..], 1210),
            (b"{\"fusion\":\"max\"}", 1210),
            (b"{\"nope\":1}", 1210),
            (b"{\"text_weight\":-1}", 1210),
            (b"{\"text_weight\":1e308,\"vector_weight\":1e308}", 1210),
            (b"{\"text_weight\":0,\"vector_weight\":0}", 1210),
            (b"{\"candidates\":0}", 39738),
            (b"{\"candidates\":10001}", 39738),
            (b"{\"candidates\":2.5}", 39738),
            (b"{\"exact\":1}", 1210),
            (b"not json", 1210),
        ] {
            assert_eq!(
                HybridOptions::parse(Some(text)).unwrap_err().code,
                code,
                "{}",
                String::from_utf8_lossy(text)
            );
        }
    }

    #[test]
    fn scores_round_trip_by_key() {
        let keys = vec![
            (
                vec![Value::Int(3), Value::Str("a\u{1e}b\u{1f}".into())],
                0.25,
            ),
            (vec![Value::Int(-1), Value::Null], f64::MIN_POSITIVE),
            (
                vec![Value::UInt(7), Value::Bytes(vec![0x1e, 0x1f, 0].into())],
                1.0 / 3.0,
            ),
        ];
        let map = decode_scores(&encode_scores(&keys)).unwrap();
        assert_eq!(map.len(), 3);
        for (k, s) in &keys {
            assert_eq!(map[&key_text(k)].to_bits(), s.to_bits());
        }
        assert!(!map.contains_key(&key_text(&[Value::Int(3), Value::Str("a".into())])));
        assert_eq!(decode_scores(b""), Some(HashMap::new()));
        assert_eq!(decode_scores(b"short\x1e"), None);
    }

    #[test]
    fn rrf_and_score_fusion() {
        let o = HybridOptions::default();
        let both = Place {
            text: Some((1, 3.0)),
            vector: Some((2, 0.5)),
        };
        let f = fuse(&both, VecMetric::Cosine, &o);
        assert!((f - (1.0 / 61.0 + 1.0 / 62.0)).abs() < 1e-12);
        let text_only = Place {
            text: Some((1, 3.0)),
            vector: None,
        };
        assert!((fuse(&text_only, VecMetric::Cosine, &o) - 1.0 / 61.0).abs() < 1e-12);
        let weighted = HybridOptions {
            text_weight: 3.0,
            ..o
        };
        assert!((fuse(&text_only, VecMetric::Cosine, &weighted) - 3.0 / 61.0).abs() < 1e-12);

        let s = HybridOptions {
            fusion: Fusion::Score,
            ..o
        };
        let want = f64::midpoint(1.0 - 0.25, 1.0 / (1.0 + (-3.0f64).exp()));
        assert!((fuse(&both, VecMetric::Cosine, &s) - want).abs() < 1e-12);
        let vec_only = Place {
            text: None,
            vector: Some((1, 1.0)),
        };
        assert!((fuse(&vec_only, VecMetric::Euclidean, &s) - 0.25).abs() < 1e-12);
        assert!((vector_score(VecMetric::Cosine, 2.0)).abs() < 1e-12);
        assert!((vector_score(VecMetric::Cosine, 0.0) - 1.0).abs() < 1e-12);
    }
}
