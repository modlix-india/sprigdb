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

use sprig_engine::keys::memcmp;
use sprig_engine::keys::typed::{self, KeyColumn};
use sprig_engine::row::{ColumnType, Value};

use crate::error::{Result, SqlError};
use crate::expr::{Env, Expr, Node};
use crate::types::ExprType;

use super::json::{J, parse};
use super::vecsearch::VecMetric;

/// The function's name.
pub(crate) const NAME: &str = "SPRIG_HYBRID";

/// What the planner turns a served call into:
/// `SPRIG_HYBRID_SCORE(<fused scores>, primary key columns...)`, the row's
/// fused score by a hash lookup of its key (an error for any other row).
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

/// The bytes a row's primary key is looked up by: the storage key
/// encoding of each value under its column's type
/// ([`sprig_engine::keys::typed`]), so two values the key treats as one
/// are one here too (`-0.0` and `0.0`, `'a'` and `'A '` under a
/// case-insensitive collation), whatever form the value arrived in. A
/// `DECIMAL` is written without its scale (`1.0` and `1.00` alike), which
/// its column type would otherwise insist on.
///
/// # Errors
/// The counts differ, or a value isn't one of its column's type (1105).
pub fn key_bytes(types: &[ColumnType], key: &[Value]) -> Result<Vec<u8>> {
    if types.len() != key.len() {
        return Err(lookup_failed(&format!(
            "a key of {} columns was given {} values",
            types.len(),
            key.len()
        )));
    }
    let mut out = Vec::new();
    for (ty, v) in types.iter().zip(key) {
        if let Value::Decimal(d) = v {
            memcmp::put_null_marker(&mut out, false);
            memcmp::put_decimal(&mut out, d.is_negative(), d.int_digits(), d.frac_digits());
            continue;
        }
        typed::encode_column(&mut out, &KeyColumn::new(*ty).nullable(), v)
            .map_err(|e| lookup_failed(&e.to_string()))?;
    }
    Ok(out)
}

/// A key the scores can't be looked up by, or a row they don't hold: the
/// planner's rewrite went wrong somewhere, never an answer of 0.
fn lookup_failed(why: &str) -> SqlError {
    SqlError::new(1105, "HY000", format!("SPRIG_HYBRID_SCORE: {why}"))
}

/// The fused scores as the first argument of `SPRIG_HYBRID_SCORE`: per
/// row, its [`key_bytes`] under `types` (length first, 4 bytes big-endian),
/// then its score's bits (8 bytes big-endian).
///
/// # Errors
/// A key isn't one of `types` (1105).
pub fn encode_scores(types: &[ColumnType], scores: &[(Vec<Value>, f64)]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for (k, s) in scores {
        let key = key_bytes(types, k)?;
        let len = u32::try_from(key.len()).map_err(|_| lookup_failed("a key over 4 GB"))?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&key);
        out.extend_from_slice(&s.to_bits().to_be_bytes());
    }
    Ok(out)
}

fn decode_scores(mut b: &[u8]) -> Option<HashMap<Vec<u8>, f64>> {
    let mut map = HashMap::new();
    while !b.is_empty() {
        let (len, rest) = b.split_first_chunk::<4>()?;
        let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
        let (key, rest) = rest.split_at_checked(len)?;
        let (bits, rest) = rest.split_first_chunk::<8>()?;
        map.insert(key.to_vec(), f64::from_bits(u64::from_be_bytes(*bits)));
        b = rest;
    }
    Some(map)
}

/// Compiles `SPRIG_HYBRID_SCORE(scores, pk...)`: `args[0]` is the planner's
/// constant ([`encode_scores`]), the others the primary key's columns;
/// `nodes` the compiled arguments. A row whose key the scores don't hold
/// is an error (1105), not a score of 0.
pub(crate) fn build_scores(args: &[Expr], nodes: Vec<Node>, _env: Env<'_>) -> Result<Node> {
    let blob = match args.first() {
        Some(Expr::Typed(t)) => match &t.0 {
            Value::Bytes(b) | Value::Str(b) => b.clone(),
            _ => return Err(SqlError::param_count("sprig_hybrid_score")),
        },
        _ => return Err(SqlError::param_count("sprig_hybrid_score")),
    };
    let types: Vec<ColumnType> = args
        .iter()
        .skip(1)
        .map(|a| match a {
            Expr::Column(c) => Some(c.ty),
            _ => None,
        })
        .collect::<Option<_>>()
        .ok_or_else(|| SqlError::param_count("sprig_hybrid_score"))?;
    let map =
        Arc::new(decode_scores(&blob).ok_or_else(|| SqlError::param_count("sprig_hybrid_score"))?);
    let pk: Vec<Node> = nodes.into_iter().skip(1).collect();
    if pk.is_empty() || pk.len() != types.len() {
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
            match map.get(&key_bytes(&types, &key)?) {
                Some(s) => Ok(Value::Double(*s)),
                None => Err(lookup_failed("a row the fused scores don't hold")),
            }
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
        let types = [ColumnType::int(false), ColumnType::VarBinary { bytes: 8 }];
        let keys = vec![
            (vec![Value::Int(3), Value::bytes(b"a\x1eb\x1f")], 0.25),
            (vec![Value::Int(-1), Value::Null], f64::MIN_POSITIVE),
            (
                vec![Value::Int(7), Value::bytes(&[0x1e, 0x1f, 0])],
                1.0 / 3.0,
            ),
        ];
        let map = decode_scores(&encode_scores(&types, &keys).unwrap()).unwrap();
        assert_eq!(map.len(), 3);
        for (k, s) in &keys {
            assert_eq!(map[&key_bytes(&types, k).unwrap()].to_bits(), s.to_bits());
        }
        let other = key_bytes(&types, &[Value::Int(3), Value::bytes(b"a")]).unwrap();
        assert!(!map.contains_key(&other));
        assert_eq!(decode_scores(b""), Some(HashMap::new()));
        assert_eq!(decode_scores(b"\0\0\0\x09short"), None);
        assert_eq!(decode_scores(b"\0\0\0\x01a\0\0"), None);
        // A value of another type, or a count that differs: 1105.
        assert_eq!(
            key_bytes(&types, &[Value::str("x"), Value::Null])
                .unwrap_err()
                .code,
            1105
        );
        assert_eq!(key_bytes(&types, &[Value::Int(1)]).unwrap_err().code, 1105);
    }

    /// Keys that are one key to storage are one key to the lookup.
    #[test]
    fn equal_keys_look_up_alike() {
        use sprig_engine::keys::collation::Collation;
        use sprig_engine::row::Decimal;
        let one = |ty: ColumnType, v: Value| key_bytes(&[ty], &[v]).unwrap();
        // DOUBLE: -0.0 is 0.0.
        assert_eq!(
            one(ColumnType::Double, Value::Double(-0.0)),
            one(ColumnType::Double, Value::Double(0.0))
        );
        assert_ne!(
            one(ColumnType::Double, Value::Double(1.0)),
            one(ColumnType::Double, Value::Double(0.0))
        );
        assert_eq!(
            one(ColumnType::Float, Value::Float(-0.0)),
            one(ColumnType::Float, Value::Float(0.0))
        );
        // DECIMAL: the scale doesn't matter, the number does.
        let dec = ColumnType::Decimal {
            precision: 10,
            scale: 2,
        };
        let d = |s: &str| Value::Decimal(Decimal::parse(s).unwrap());
        assert_eq!(one(dec, d("1.5")), one(dec, d("1.50")));
        assert_eq!(one(dec, d("1.5")), one(dec, d("1.500")));
        assert_eq!(one(dec, d("0.00")), one(dec, d("-0.0")));
        assert_ne!(one(dec, d("1.5")), one(dec, d("1.05")));
        assert_ne!(one(dec, d("1.5")), one(dec, d("-1.5")));
        // Collated strings: what the collation calls equal (case, trailing
        // pad spaces) is one key; a binary collation tells them apart.
        let ci = ColumnType::VarChar {
            chars: 20,
            collation: Collation::Utf8mb4GeneralCi,
        };
        assert_eq!(one(ci, Value::str("Abc")), one(ci, Value::str("aBC ")));
        assert_ne!(one(ci, Value::str("abc")), one(ci, Value::str("abd")));
        let bin = ColumnType::VarChar {
            chars: 20,
            collation: Collation::Utf8mb4Bin,
        };
        assert_ne!(one(bin, Value::str("Abc")), one(bin, Value::str("abc")));
        // A composite key: the parts can't run into each other.
        let two = [ci, ColumnType::int(false)];
        assert_ne!(
            key_bytes(&two, &[Value::str("a"), Value::Int(12)]).unwrap(),
            key_bytes(&two, &[Value::str("a1"), Value::Int(2)]).unwrap()
        );
    }

    /// The compiled lookup: a key the scores hold (in any equal form) gets
    /// its score; any other row is 1105, never 0.
    #[test]
    fn a_lookup_miss_is_an_error() {
        use crate::expr::ColumnRef;
        let ty = ColumnType::Double;
        let blob = encode_scores(&[ty], &[(vec![Value::Double(0.0)], 0.5)]).unwrap();
        let call = Expr::Func(
            SCORE_NAME.to_owned(),
            vec![
                Expr::Typed(Box::new((
                    Value::Bytes(blob.into()),
                    ExprType::string(
                        0,
                        sprig_engine::keys::collation::Collation::Binary,
                        crate::types::Derivation::Implicit,
                    ),
                ))),
                Expr::Column(ColumnRef {
                    slot: 0,
                    ty,
                    nullable: false,
                    name: "k".into(),
                    mb3: false,
                    zerofill: 0,
                }),
            ],
        );
        let session = crate::Session::new(crate::Persona::MariaDb);
        let c = crate::compile(&call, &session).unwrap();
        let mut ctx = crate::Ctx::new(&session);
        for k in [0.0, -0.0] {
            assert_eq!(
                c.eval(&mut ctx, &[Value::Double(k)]).unwrap(),
                Value::Double(0.5)
            );
        }
        assert_eq!(
            c.eval(&mut ctx, &[Value::Double(1.0)]).unwrap_err().code,
            1105
        );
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
