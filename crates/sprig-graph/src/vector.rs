//! Neo4j's vector indexes on native graphs: `CREATE VECTOR INDEX`'s
//! options, which stored values a vector index holds, Neo4j's similarity
//! scores and `db.index.vector.queryNodes`.
//!
//! ```text
//! CREATE VECTOR INDEX name [IF NOT EXISTS] FOR (n:Label) ON n.prop
//!   OPTIONS {indexConfig: {`vector.dimensions`: d,
//!                          `vector.similarity_function`: 'cosine'|'euclidean'}}
//! CALL db.index.vector.queryNodes(name, k, vector) YIELD node, score
//! ```
//!
//! A node is in the index when it has the label and the property is a list
//! of `d` finite numbers (any length without `vector.dimensions`; a query
//! then finds the vectors of its own length), and, for cosine, not all
//! zero. Scores are Neo4j's: cosine `(1 + cos) / 2`, euclidean
//! `1 / (1 + d^2)`, both as 32-bit floats. The k best come back by score,
//! ties by node id.
//!
//! The search is exact: a scan of the label's nodes in the statement's
//! transaction, so it sees the statement's own writes and every
//! committed one, and goes through the store's visibility rules. The
//! apply-time graph takes over once it serves graph sources; the scan stays
//! its oracle.

use std::collections::BTreeMap;

use serde_json::Value as Json;
use sprig_common::{Result, SprigCode, SprigError};

use crate::ast::{Entity, Expr, IndexKind, Similarity, VectorConfig};
use crate::eval::{Params, Row, eval};
use crate::store::{GraphStore, IndexDef, NodeRow, Scan};
use crate::value::Value;

/// The procedure's name as the parser keeps it (lower case).
pub const QUERY_NODES: &str = "db.index.vector.querynodes";

/// The index provider `SHOW INDEXES` names (Neo4j 5.26's).
pub const PROVIDER: &str = "vector-2.0";

/// Largest `vector.dimensions`, as Neo4j allows.
pub const MAX_DIMS: i64 = 4096;

/// Nodes read per scan page.
const PAGE: usize = 1000;

fn invalid(msg: impl std::fmt::Display) -> SprigError {
    SprigError::new(
        SprigCode::GraphDefinitionInvalid,
        format!("[Neo.ClientError.General.InvalidArguments] {msg}"),
    )
}

fn argument(msg: impl std::fmt::Display) -> SprigError {
    SprigError::new(
        SprigCode::GraphPropertyType,
        format!("[Neo.ClientError.Statement.ArgumentError] {msg}"),
    )
}

fn type_error(msg: impl std::fmt::Display) -> SprigError {
    SprigError::new(
        SprigCode::GraphPropertyType,
        format!("[Neo.ClientError.Statement.TypeError] {msg}"),
    )
}

fn syntax(msg: impl std::fmt::Display) -> SprigError {
    SprigError::new(SprigCode::GraphSyntax, msg.to_string())
}

/// The keys `indexConfig` accepts (Neo4j's, quantization included).
const KNOWN: &[&str] = &[
    "vector.dimensions",
    "vector.similarity_function",
    "vector.hnsw.m",
    "vector.hnsw.ef_construction",
    "vector.quantization.enabled",
    "vector.quantization.type",
    "vector.default_search_expansion_factor",
];

/// `OPTIONS {...}` of `CREATE VECTOR INDEX`.
///
/// # Errors
/// Neo4j's `InvalidArguments` for a value out of range or of the wrong
/// type, or an unknown setting; a syntax error for options other than
/// `indexConfig`.
pub fn config_of(options: &Expr) -> Result<VectorConfig> {
    let v = eval(options, &Row::default(), &Params::new())?;
    let Value::Map(m) = v else {
        return Err(syntax("OPTIONS must be a map"));
    };
    let mut cfg = VectorConfig::default();
    for (k, v) in m {
        if k != "indexConfig" {
            return Err(syntax(format!(
                "Invalid input '{k}' for 'OPTIONS'. Expected 'indexConfig'."
            )));
        }
        let Value::Map(c) = v else {
            return Err(invalid(
                "Could not create vector index: 'indexConfig' must be a map",
            ));
        };
        for (key, val) in &c {
            if !KNOWN.contains(&key.as_str()) {
                return Err(invalid(format!(
                    "Could not create vector index with specified index config '{{{key}: {}}}'. '{key}' is an unrecognized setting. Supported: [{}]",
                    val.display(),
                    {
                        let mut s: Vec<&str> = KNOWN.to_vec();
                        s.sort_unstable();
                        s.join(", ")
                    }
                )));
            }
            let int = |what: &str| -> Result<i64> {
                match val {
                    Value::Int(i) => Ok(*i),
                    _ => Err(invalid(format!(
                        "Could not create vector index with specified index config '{what}'. Expected an Integer."
                    ))),
                }
            };
            match key.as_str() {
                "vector.dimensions" => {
                    let d = int(key)?;
                    if !(1..=MAX_DIMS).contains(&d) {
                        return Err(invalid(format!(
                            "'vector.dimensions' must be between 1 and {MAX_DIMS} inclusively"
                        )));
                    }
                    cfg.dims = u32::try_from(d).ok();
                }
                "vector.similarity_function" => {
                    let Value::String(s) = val else {
                        return Err(invalid(
                            "Could not create vector index with specified index config 'vector.similarity_function'. Expected a String.",
                        ));
                    };
                    cfg.similarity = match s.to_ascii_uppercase().as_str() {
                        "COSINE" => Similarity::Cosine,
                        "EUCLIDEAN" => Similarity::Euclidean,
                        other => {
                            return Err(invalid(format!(
                                "'{other}' is an unsupported 'vector.similarity_function'. Supported: [COSINE, EUCLIDEAN]"
                            )));
                        }
                    };
                }
                "vector.hnsw.m" => {
                    let m = int(key)?;
                    if !(1..=512).contains(&m) {
                        return Err(invalid(
                            "'vector.hnsw.m' must be between 1 and 512 inclusively",
                        ));
                    }
                    cfg.m = u32::try_from(m).unwrap_or(16);
                }
                "vector.hnsw.ef_construction" => {
                    let e = int(key)?;
                    if !(1..=3200).contains(&e) {
                        return Err(invalid(
                            "'vector.hnsw.ef_construction' must be between 1 and 3200 inclusively",
                        ));
                    }
                    cfg.ef_construction = u32::try_from(e).unwrap_or(100);
                }
                // Quantization changes only the graph's own copy; the
                // search re-ranks exactly.
                _ => {}
            }
        }
    }
    Ok(cfg)
}

/// `SHOW INDEXES`' `indexConfig` of a vector index (Neo4j 5.26's keys).
#[must_use]
pub fn index_config(c: &VectorConfig) -> BTreeMap<String, Value> {
    let mut m = BTreeMap::new();
    if let Some(d) = c.dims {
        m.insert("vector.dimensions".into(), Value::Int(i64::from(d)));
    }
    m.insert(
        "vector.similarity_function".into(),
        Value::str(match c.similarity {
            Similarity::Cosine => "COSINE",
            Similarity::Euclidean => "EUCLIDEAN",
        }),
    );
    m.insert("vector.quantization.enabled".into(), Value::Bool(true));
    m.insert("vector.hnsw.m".into(), Value::Int(i64::from(c.m)));
    m.insert(
        "vector.hnsw.ef_construction".into(),
        Value::Int(i64::from(c.ef_construction)),
    );
    m
}

/// The vector a stored property value holds for an index of `cfg`, of
/// length `want` (`None`: the index's own, or any).
#[must_use]
pub fn stored_vector(v: &Json, cfg: &VectorConfig, want: Option<usize>) -> Option<Vec<f64>> {
    let Json::Array(items) = v else { return None };
    let dims = cfg.dims.and_then(|d| usize::try_from(d).ok()).or(want);
    if items.is_empty() || dims.is_some_and(|d| d != items.len()) {
        return None;
    }
    let x: Vec<f64> = items
        .iter()
        .map(|i| i.as_f64().filter(|f| f.is_finite()))
        .collect::<Option<_>>()?;
    if cfg.similarity == Similarity::Cosine && x.iter().all(|f| *f == 0.0) {
        return None;
    }
    Some(x)
}

/// Neo4j's similarity score of `q` and `v` (equal lengths), as a 32-bit
/// float.
#[must_use]
pub fn score(sim: Similarity, q: &[f64], v: &[f64]) -> f64 {
    let s = match sim {
        Similarity::Cosine => {
            let dot: f64 = q.iter().zip(v).map(|(a, b)| a * b).sum();
            let nq: f64 = q.iter().map(|a| a * a).sum::<f64>().sqrt();
            let nv: f64 = v.iter().map(|a| a * a).sum::<f64>().sqrt();
            let cos = (dot / (nq * nv)).clamp(-1.0, 1.0);
            f64::midpoint(1.0, cos)
        }
        Similarity::Euclidean => {
            let d2: f64 = q.iter().zip(v).map(|(a, b)| (a - b) * (a - b)).sum();
            1.0 / (1.0 + d2)
        }
    };
    #[allow(clippy::cast_possible_truncation)]
    f64::from(s as f32)
}

/// The query vector argument, checked as Neo4j checks it.
///
/// # Errors
/// Neo4j's errors for null, a non-list, a non-finite or (cosine) zero
/// vector, or a length the index doesn't have.
pub fn query_vector(def: &IndexDef, cfg: &VectorConfig, v: &Value) -> Result<Vec<f64>> {
    let items = match v {
        Value::Null => return Err(argument("'query' must not be null")),
        Value::List(items) => items,
        _ => return Err(type_error("'query' must be a non-null numerical array")),
    };
    let bad = || {
        argument(format!(
            "Vector must only contain finite values, and have positive and finite l2-norm. Provided: List{{{}}}",
            items.iter().map(java_like).collect::<Vec<_>>().join(", ")
        ))
    };
    let mut q = Vec::with_capacity(items.len());
    for i in items {
        #[allow(clippy::cast_precision_loss)]
        let x = match i {
            Value::Int(n) => *n as f64,
            Value::Float(f) => *f,
            _ => return Err(bad()),
        };
        if !x.is_finite() {
            return Err(bad());
        }
        q.push(x);
    }
    if q.is_empty() || (cfg.similarity == Similarity::Cosine && q.iter().all(|x| *x == 0.0)) {
        return Err(bad());
    }
    if let Some(d) = cfg.dims
        && usize::try_from(d).ok() != Some(q.len())
    {
        return Err(type_error(format!(
            "Vector index '{}' has a configured dimensionality of {d}, but the provided vector has dimension {}.",
            def.name,
            q.len()
        )));
    }
    Ok(q)
}

/// The vector index called `name` on nodes, or Neo4j's error.
///
/// # Errors
/// `IndexNotFound` for no vector index of that name; `ArgumentError` for
/// an index on relationships.
pub fn node_index(defs: &[IndexDef], name: &str) -> Result<(IndexDef, VectorConfig)> {
    let found = defs
        .iter()
        .find(|d| d.name == name)
        .and_then(|d| match d.kind {
            IndexKind::Vector(c) => Some((d.clone(), c)),
            _ => None,
        });
    let Some((d, c)) = found else {
        return Err(SprigError::new(
            SprigCode::GraphDefinitionInvalid,
            format!("[Neo.ClientError.Schema.IndexNotFound] No such index '{name}'"),
        ));
    };
    if d.entity == Entity::Relationship {
        return Err(argument(format!(
            "The '{name}' index is an index on RELATIONSHIP, so it cannot be queried for nodes."
        )));
    }
    Ok((d, c))
}

/// The `k` nodes of index `def` most similar to `q`, with their scores:
/// best first, ties by id.
///
/// # Errors
/// The store's.
pub async fn query_nodes(
    store: &mut dyn GraphStore,
    def: &IndexDef,
    cfg: &VectorConfig,
    k: usize,
    q: &[f64],
) -> Result<Vec<(NodeRow, f64)>> {
    let Some(prop) = def.props.first() else {
        return Ok(Vec::new());
    };
    let mut best: Vec<(f64, u64)> = Vec::new();
    let mut after = None;
    loop {
        let rows = store
            .scan(&Scan {
                label: Some(def.token_id),
                after,
                limit: Some(PAGE),
                keys: Some(vec![prop.clone()]),
                ..Scan::default()
            })
            .await?;
        let Some(last) = rows.last().map(|r| r.id) else {
            break;
        };
        let full = rows.len() >= PAGE;
        for r in rows {
            if !r.labels.contains(&def.token_id) {
                continue;
            }
            let Some(v) = r
                .props
                .get(prop)
                .and_then(|v| stored_vector(v, cfg, Some(q.len())))
            else {
                continue;
            };
            best.push((score(cfg.similarity, q, &v), r.id));
        }
        // Keep the list short: the best k so far.
        if best.len() > k.saturating_mul(4).max(PAGE) {
            sort_best(&mut best);
            best.truncate(k);
        }
        if !full {
            break;
        }
        after = Some(last);
    }
    sort_best(&mut best);
    best.truncate(k);
    let ids: Vec<u64> = best.iter().map(|(_, id)| *id).collect();
    let mut nodes: BTreeMap<u64, NodeRow> = store
        .nodes(&ids)
        .await?
        .into_iter()
        .map(|n| (n.id, n))
        .collect();
    Ok(best
        .into_iter()
        .filter_map(|(s, id)| nodes.remove(&id).map(|n| (n, s)))
        .collect())
}

fn sort_best(v: &mut [(f64, u64)]) {
    v.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
}

/// A list element as Neo4j's messages print it: `Double(1.000000e+00)`,
/// `Long(1)`, `String("a")`.
fn java_like(v: &Value) -> String {
    match v {
        Value::Float(f) => {
            let e = format!("{f:.6e}");
            let (m, x) = e.split_once('e').unwrap_or((&e, "0"));
            let x: i32 = x.parse().unwrap_or(0);
            format!(
                "Double({m}e{}{:02})",
                if x < 0 { '-' } else { '+' },
                x.unsigned_abs()
            )
        }
        Value::Int(i) => format!("Long({i})"),
        Value::String(s) => format!("String(\"{s}\")"),
        other => other.display(),
    }
}

/// A value's type as Neo4j's messages name it (`Float`, `String`).
fn neo_type(v: &Value) -> String {
    let t = v.type_name().to_ascii_lowercase();
    let mut c = t.chars();
    c.next()
        .map(|f| f.to_ascii_uppercase().to_string() + c.as_str())
        .unwrap_or_default()
}

/// Checks `queryNodes`' arguments: the index name, `k` and the vector.
///
/// # Errors
/// Neo4j's syntax error for the wrong number of arguments or a `k` that
/// isn't an integer, and its `ArgumentError` for `k` out of range.
pub fn check_args(vals: &[Value]) -> Result<(String, usize)> {
    const SIG: &str = "Procedure db.index.vector.queryNodes has signature: db.index.vector.queryNodes(indexName :: STRING, numberOfNearestNeighbours :: INTEGER, query :: ANY) :: node :: NODE, score :: FLOAT";
    if vals.len() > 3 {
        return Err(syntax(format!(
            "Procedure call provides too many arguments: got {} expected no more than 3.\n\n{SIG}",
            vals.len()
        )));
    }
    if vals.len() < 3 {
        return Err(syntax(format!(
            "Procedure call does not provide the required number of arguments: got {} expected at least 3 (total: 3, 0 of which have default values).\n\n{SIG}",
            vals.len()
        )));
    }
    let Value::String(name) = &vals[0] else {
        return Err(syntax(format!(
            "Type mismatch: expected String but was {}",
            neo_type(&vals[0])
        )));
    };
    let k = match &vals[1] {
        Value::Int(k) => *k,
        other => {
            return Err(syntax(format!(
                "Type mismatch: expected Integer but was {}",
                neo_type(other)
            )));
        }
    };
    if !(1..=i64::from(i32::MAX)).contains(&k) {
        return Err(argument(
            "'numberOfNearestNeighbours' must be between 1 and 2147483647 inclusively",
        ));
    }
    Ok((name.clone(), usize::try_from(k).unwrap_or(usize::MAX)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(sim: Similarity, dims: Option<u32>) -> VectorConfig {
        VectorConfig {
            dims,
            similarity: sim,
            ..VectorConfig::default()
        }
    }

    #[test]
    fn scores_are_neo4js() {
        // As a neo4j:2026.10.1 container answers (sprig-gateway tests/data/vector_kvg_neo4j.json).
        let q = [0.31, 0.2, 0.5];
        assert!(
            (score(Similarity::Cosine, &q, &[0.3, 0.1, 0.7]) - 0.985_037_207_603_454_6).abs()
                < 1e-7
        );
        assert!(
            (score(Similarity::Cosine, &q, &[-0.2, 0.9, 0.15]) - 0.666_262_626_647_949_2).abs()
                < 1e-7
        );
        // Exactly Neo4j's 32-bit values.
        for (got, want) in [
            (
                score(Similarity::Euclidean, &[0.0; 3], &[1.0, 0.0, 0.0]),
                0.5,
            ),
            (
                score(Similarity::Euclidean, &[0.0; 3], &[0.0, 2.0, 0.0]),
                0.200_000_002_980_232_24,
            ),
            (
                score(Similarity::Euclidean, &[0.5, 0.0, 0.0], &[1.0, 0.0, 0.0]),
                0.800_000_011_920_929,
            ),
            (
                score(Similarity::Cosine, &[1.0, 0.0], &[0.5, 0.5]),
                0.853_553_414_344_787_6,
            ),
        ] {
            assert_eq!(got.to_bits(), f64::to_bits(want), "{got} {want}");
        }
    }

    use std::sync::Arc;

    use crate::engine::EngineGraph;
    use crate::exec::Budgets;
    use crate::mem::MemStore;

    async fn on_mem(s: &mut MemStore, q: &str) -> Result<Vec<String>> {
        let o = crate::execute(s, q, &Params::new(), &Budgets::default()).await?;
        Ok(rows(&o))
    }

    fn rows(o: &crate::Output) -> Vec<String> {
        o.rows
            .iter()
            .map(|r| r.iter().map(Value::display).collect::<Vec<_>>().join("|"))
            .collect()
    }

    async fn on_engine(g: &Arc<EngineGraph>, q: &str) -> Result<Vec<String>> {
        let mut tx = g.begin(true);
        let r = {
            let mut s = g.store(&mut tx);
            crate::execute(&mut s, q, &Params::new(), &Budgets::default()).await
        };
        match r {
            Ok(o) => {
                tx.commit(g).await?;
                Ok(rows(&o))
            }
            Err(e) => {
                tx.rollback();
                Err(e)
            }
        }
    }

    /// The same statements and answers on the in-memory and the engine
    /// stores (answers recorded from neo4j:2026.10.1; ties by node id).
    const SCRIPT: &[(&str, &[&str])] = &[
        (
            "CREATE VECTOR INDEX emb IF NOT EXISTS FOR (n:Doc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}",
            &[],
        ),
        (
            "CREATE VECTOR INDEX emb2 FOR (n:Doc) ON (n.w) OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'euclidean'}}",
            &[],
        ),
        (
            "CREATE VECTOR INDEX emb IF NOT EXISTS FOR (n:Doc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}",
            &[],
        ),
        ("CREATE INDEX r FOR (n:Doc) ON (n.v)", &[]),
        (
            "CREATE (:Doc {id:1, v:[0.3,0.1,0.7], w:[1.0,0.0,0.0]}), (:Doc {id:2, v:[-0.2,0.9,0.15], w:[0.0,2.0,0.0]}), (:Doc {id:3, v:[0.0,0.0,0.0], w:[3.0,0.0,0.0]}), (:Doc {id:4, v:[1,2], w:'x'}), (:Doc {id:5, v:[1,2,3]}), (:Doc {id:6, v:'str'}), (:Doc {id:7, v:[0.6,0.6,0.1]}), (:Other {id:8, v:[0.3,0.1,0.7]})",
            &[],
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 10, [0.31,0.2,0.5]) YIELD node, score RETURN node.id AS id, round(score * 1000000) AS s",
            &["1|985037.0", "5|975279.0", "7|835281.0", "2|666263.0"],
        ),
        (
            "CALL db.index.vector.queryNodes('emb2', 10, [0.0,0.0,0.0]) YIELD node, score RETURN node.id, score",
            &["1|0.5", "2|0.20000000298023224", "3|0.10000000149011612"],
        ),
        (
            "CALL db.index.vector.queryNodes('emb2', 2, [0.5,0.0,0.0]) YIELD node, score RETURN node.id, score",
            &["1|0.800000011920929", "2|0.190476194024086"],
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2, [0.31,0.2,0.5]) YIELD node AS n, score AS s WHERE s > 0.98 RETURN n.id",
            &["1"],
        ),
        (
            "UNWIND [[1,0,0],[0,1,0]] AS q CALL db.index.vector.queryNodes('emb2', 1, q) YIELD node RETURN node.id",
            &["1", "2"],
        ),
        ("MATCH (d:Doc {id: 7}) SET d.v = [0.31, 0.2, 0.5]", &[]),
        ("MATCH (d:Doc {id: 1}) REMOVE d:Doc", &[]),
        (
            "CALL db.index.vector.queryNodes('emb', 1, [0.31,0.2,0.5]) YIELD node, score RETURN node.id, score",
            &["7|1.0"],
        ),
        (
            "SHOW VECTOR INDEXES YIELD name, type, entityType, labelsOrTypes, properties, indexProvider, state",
            &[
                "emb|VECTOR|NODE|[\"Doc\"]|[\"v\"]|vector-2.0|ONLINE",
                "emb2|VECTOR|NODE|[\"Doc\"]|[\"w\"]|vector-2.0|ONLINE",
            ],
        ),
        ("DROP INDEX emb2", &[]),
        ("SHOW VECTOR INDEXES YIELD name", &["emb"]),
        (
            "SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP'",
            &["emb|VECTOR", "r|RANGE"],
        ),
        ("MATCH (d:Doc) WHERE d.v = [1, 2, 3] RETURN d.id", &["5"]),
    ];

    /// Statements and the error each gives (its Neo4j code and text).
    const ERRORS: &[(&str, &str)] = &[
        (
            "CREATE VECTOR INDEX emb FOR (n:Doc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}",
            "EquivalentSchemaRuleAlreadyExists",
        ),
        (
            "CREATE VECTOR INDEX emb3 FOR (n:Doc) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 4}}",
            "There already exists an index (:Doc {v}).",
        ),
        (
            "CREATE VECTOR INDEX bad FOR (n:B) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 0}}",
            "'vector.dimensions' must be between 1 and 4096 inclusively",
        ),
        (
            "CREATE VECTOR INDEX bad FOR (n:B) ON n.v OPTIONS {indexConfig: {`vector.similarity_function`: 'dot'}}",
            "'DOT' is an unsupported 'vector.similarity_function'. Supported: [COSINE, EUCLIDEAN]",
        ),
        (
            "CREATE VECTOR INDEX bad FOR (n:B) ON n.v OPTIONS {indexConfig: {`vector.dimensions`: 2.0}}",
            "Expected an Integer.",
        ),
        (
            "CREATE VECTOR INDEX bad FOR (n:B) ON n.v OPTIONS {indexConfig: {`vector.bogus`: 1}}",
            "'vector.bogus' is an unrecognized setting.",
        ),
        (
            "CREATE VECTOR INDEX k FOR (n:K) ON (n.a, n.b)",
            "Only single property vector indexes are supported",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2, [0.31,0.2]) YIELD node RETURN node",
            "has a configured dimensionality of 3, but the provided vector has dimension 2.",
        ),
        (
            "CALL db.index.vector.queryNodes('nosuch', 2, [0.31,0.2,0.1]) YIELD node RETURN node",
            "[Neo.ClientError.Schema.IndexNotFound] No such index 'nosuch'",
        ),
        (
            "CALL db.index.vector.queryNodes('r', 2, [0.31,0.2,0.1]) YIELD node RETURN node",
            "No such index 'r'",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 0, [0.31,0.2,0.1]) YIELD node RETURN node",
            "'numberOfNearestNeighbours' must be between 1 and 2147483647 inclusively",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2, [0.0,0.0,0.0]) YIELD node RETURN node",
            "Vector must only contain finite values, and have positive and finite l2-norm.",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2, null) YIELD node RETURN node",
            "'query' must not be null",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2, 'x') YIELD node RETURN node",
            "'query' must be a non-null numerical array",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2.5, [1,0,0]) YIELD node RETURN node",
            "Type mismatch: expected Integer but was Float",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2, [1,0,0], 3) YIELD node RETURN node",
            "Procedure call provides too many arguments: got 4 expected no more than 3.",
        ),
        (
            "CALL db.index.vector.queryNodes('emb', 2, [1,0,0]) YIELD nope RETURN nope",
            "Unknown procedure output: `nope`",
        ),
        (
            "DROP INDEX emb2",
            "Unable to drop index called `emb2`. There is no such index.",
        ),
    ];

    fn check(q: &str, got: Result<Vec<String>>, want: &[&str]) {
        assert_eq!(got.unwrap_or_else(|e| panic!("{q}: {e}")), want, "{q}");
    }

    fn check_err(q: &str, got: Result<Vec<String>>, want: &str) {
        match got {
            Err(e) => assert!(e.message.contains(want), "{q}: {}", e.message),
            Ok(r) => panic!("{q}: no error, {r:?}"),
        }
    }

    #[tokio::test]
    async fn vector_indexes_answer_as_neo4j_on_the_memory_store() {
        let mut s = MemStore::new(1);
        for (q, want) in SCRIPT {
            check(q, on_mem(&mut s, q).await, want);
        }
        for (q, want) in ERRORS {
            check_err(q, on_mem(&mut s, q).await, want);
        }
    }

    #[tokio::test]
    async fn vector_indexes_answer_as_neo4j_on_the_engine_store() {
        let p = sprig_engine::txn::testing::MemPath::start(
            sprig_engine::txn::UnitConfig::default(),
            std::time::Duration::ZERO,
        );
        let g = EngineGraph::open(p.clone(), 7, 3, 1).unwrap();
        for (q, want) in SCRIPT {
            check(q, on_engine(&g, q).await, want);
        }
        for (q, want) in ERRORS {
            check_err(q, on_engine(&g, q).await, want);
        }
        // Another open of the graph (a restart, another node) sees the
        // definitions; writers and the planner never see them.
        let g2 = EngineGraph::open(p, 7, 3, 1).unwrap();
        check(
            "CALL db.index.vector.queryNodes('emb', 1, [0.31,0.2,0.5]) YIELD node RETURN node.id",
            on_engine(&g2, "CALL db.index.vector.queryNodes('emb', 1, [0.31,0.2,0.5]) YIELD node RETURN node.id").await,
            &["7"],
        );
        let mut tx = g2.begin(true);
        {
            let s = g2.store(&mut tx);
            assert!(
                s.indexes()
                    .iter()
                    .all(|d| !matches!(d.kind, IndexKind::Vector(_)))
            );
            assert_eq!(s.vector_indexes().len(), 1);
        }
        tx.rollback();
        assert_eq!(
            crate::engine::check_invariants(&g2).unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn stored_values_in_the_index() {
        let c = cfg(Similarity::Cosine, Some(2));
        assert!(stored_vector(&serde_json::json!([1, 2]), &c, None).is_some());
        assert!(stored_vector(&serde_json::json!([1.5, 2]), &c, None).is_some());
        assert!(stored_vector(&serde_json::json!([1, 2, 3]), &c, None).is_none());
        assert!(stored_vector(&serde_json::json!([0, 0]), &c, None).is_none());
        assert!(stored_vector(&serde_json::json!("x"), &c, None).is_none());
        assert!(stored_vector(&serde_json::json!([true, false]), &c, None).is_none());
        let e = cfg(Similarity::Euclidean, None);
        assert!(stored_vector(&serde_json::json!([0, 0]), &e, Some(2)).is_some());
        assert!(stored_vector(&serde_json::json!([0, 0, 0]), &e, Some(2)).is_none());
    }
}
