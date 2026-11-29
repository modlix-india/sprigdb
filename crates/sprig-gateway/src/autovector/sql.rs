//! `SHOW SPRIG VECTOR INDEXES [{FROM | IN} db] [LIKE 'table pattern']`:
//! every vector index of the session's visible tables (the database named,
//! else the current one, else all), with what the node knows of it.
//!
//! | Column | |
//! |---|---|
//! | `TABLE_SCHEMA`, `TABLE_NAME`, `INDEX_NAME`, `COLUMN_NAME`, `DISTANCE` | the index |
//! | `ORIGIN` | `declared` (`VECTOR INDEX`), `automatic` (`sprig_auto_v...`), `node` (made for the node's own searches) |
//! | `STATE` | `building`, `ready`, `failed`, `not built here` (another node leads the unit); automatic graphs: their record's state |
//! | `VECTORS`, `DIMENSIONS`, `M`, `EF` | the graph; `EF` the walk plans take with an automatic graph |
//! | `GRAPH_BYTES` | held in memory now |
//! | `ESTIMATED_MEMORY_BYTES`, `ESTIMATED_DISK_BYTES` | the footprint estimate (`sprig_vector::memory`) as built today (an `f32` graph held in memory, its file on disk), for the vectors it holds or, before it is built, for the column's |
//! | `DISK_GRAPH_BYTES`, `DISK_GRAPH_RESIDENT_BYTES`, `DISK_GRAPH_CACHE_BYTES` | the same index as a disk graph (int8 codes in memory, degree 64): on disk, the resident minimum, the optional cache at most |
//! | `NODE_FREE_BYTES` | the index memory free on this node now |
//! | `RECALL`, `RECALL_SAMPLES`, `RECALL_AT` | the mean recall at k of the last sampled searches re-run exactly, how many, the last one's time |
//! | `REASON` | why an automatic graph is in its state |

// Pairs such as `est_mem` / `est_disk` read best side by side.
#![allow(clippy::similar_names)]

use std::sync::Arc;

use bytes::Bytes;
use sprig_catalog::TenantCatalog;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::ColumnDef;
use sprig_sql::names::LocalAnswer;

use sprig_vector::memory;

use super::{policy, recall, store};
use crate::engine::catalog;
use crate::engine::table::VecDistance;
use crate::pipeline::text_column;
use crate::tenant::session::TenantSession;

/// The statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShowVectorIndexes {
    pub db: Option<String>,
    pub like: Option<String>,
}

const COLUMNS: [&str; 23] = [
    "TABLE_SCHEMA",
    "TABLE_NAME",
    "INDEX_NAME",
    "COLUMN_NAME",
    "DISTANCE",
    "ORIGIN",
    "STATE",
    "VECTORS",
    "DIMENSIONS",
    "M",
    "EF",
    "GRAPH_BYTES",
    "ESTIMATED_MEMORY_BYTES",
    "ESTIMATED_DISK_BYTES",
    "DISK_GRAPH_BYTES",
    "DISK_GRAPH_RESIDENT_BYTES",
    "DISK_GRAPH_CACHE_BYTES",
    "NODE_FREE_BYTES",
    "RECALL",
    "RECALL_SAMPLES",
    "RECALL_AT",
    "REASON",
    "SINCE",
];

/// The statement's columns.
pub(crate) fn columns(charset: u16) -> Vec<ColumnDef> {
    COLUMNS.iter().map(|n| text_column(n, charset)).collect()
}

fn syntax(near: &str) -> SprigError {
    SprigError::standard(
        1064,
        *b"42000",
        format!(
            "You have an error in your SQL syntax near '{near}': SHOW SPRIG VECTOR INDEXES [FROM db] [LIKE 'pattern']"
        ),
    )
}

/// Words, and quoted strings with their opening quote.
fn tokens(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut it = text.trim().trim_end_matches(';').chars().peekable();
    while let Some(c) = it.next() {
        if c.is_whitespace() {
            continue;
        }
        if c == '\'' || c == '"' || c == '`' {
            let mut s = String::from(c);
            for d in it.by_ref() {
                if d == c {
                    break;
                }
                s.push(d);
            }
            out.push(s);
            continue;
        }
        let mut w = String::from(c);
        while let Some(&d) = it.peek() {
            if d.is_whitespace() || d == '\'' || d == '"' || d == '`' {
                break;
            }
            w.push(d);
            it.next();
        }
        out.push(w);
    }
    out
}

/// The statement `text` is, if it starts `SHOW SPRIG VECTOR`.
pub(crate) fn parse(text: &[u8]) -> Option<Result<ShowVectorIndexes>> {
    let t = text.trim_ascii_start();
    if t.len() < 17 || !t[..4].eq_ignore_ascii_case(b"SHOW") {
        return None;
    }
    parse_str(std::str::from_utf8(t).ok()?)
}

fn parse_str(text: &str) -> Option<Result<ShowVectorIndexes>> {
    let t = tokens(text);
    let w = |i: usize| t.get(i).map(|x| x.to_ascii_uppercase());
    if w(0).as_deref() != Some("SHOW")
        || w(1).as_deref() != Some("SPRIG")
        || w(2).as_deref() != Some("VECTOR")
    {
        return None;
    }
    if !matches!(w(3).as_deref(), Some("INDEXES" | "INDEX" | "KEYS")) {
        return Some(Err(syntax(t.get(3).map_or("", String::as_str))));
    }
    let mut out = ShowVectorIndexes {
        db: None,
        like: None,
    };
    let mut i = 4;
    while i < t.len() {
        match w(i).as_deref() {
            Some("FROM" | "IN") if out.db.is_none() => {
                let Some(d) = t.get(i + 1) else {
                    return Some(Err(syntax("FROM")));
                };
                out.db = Some(d.trim_start_matches('`').to_owned());
                i += 2;
            }
            Some("LIKE") if out.like.is_none() => {
                let Some(p) = t
                    .get(i + 1)
                    .filter(|p| p.starts_with('\'') || p.starts_with('"'))
                else {
                    return Some(Err(syntax("LIKE")));
                };
                out.like = Some(p[1..].to_owned());
                i += 2;
            }
            _ => return Some(Err(syntax(&t[i]))),
        }
    }
    Some(Ok(out))
}

/// SQL `LIKE` with `%` and `_`, case-insensitive.
fn like(pattern: &str, s: &str) -> bool {
    fn go(p: &[char], s: &[char]) -> bool {
        match p.split_first() {
            None => s.is_empty(),
            Some(('%', rest)) => (0..=s.len()).any(|i| go(rest, &s[i..])),
            Some(('_', rest)) => !s.is_empty() && go(rest, &s[1..]),
            Some(('\\', rest)) if !rest.is_empty() => {
                !s.is_empty() && s[0] == rest[0] && go(&rest[1..], &s[1..])
            }
            Some((c, rest)) => !s.is_empty() && s[0] == *c && go(rest, &s[1..]),
        }
    }
    let p: Vec<char> = pattern.to_lowercase().chars().collect();
    let s: Vec<char> = s.to_lowercase().chars().collect();
    go(&p, &s)
}

// A row's cell: `None` is SQL NULL.
#[allow(clippy::unnecessary_wraps)]
fn t(s: impl AsRef<str>) -> Option<Bytes> {
    Some(Bytes::copy_from_slice(s.as_ref().as_bytes()))
}

fn n(x: u64) -> Option<Bytes> {
    t(x.to_string())
}

fn at(us: u64) -> Option<Bytes> {
    (us > 0)
        .then(|| {
            t(sprig_approvals::events::rfc3339(
                i64::try_from(us).unwrap_or(i64::MAX),
            ))
        })
        .flatten()
}

/// What an index holds (vectors, dimensions, M, bytes), and what its
/// estimates are of: (vectors, dimensions, M).
type Held = ([Option<Bytes>; 4], Option<(u64, usize, usize)>);

/// The answer.
///
/// # Errors
/// The records couldn't be read.
#[allow(clippy::too_many_lines)] // one row builder per kind of index
pub(crate) async fn execute(
    ts: &TenantSession,
    cat: &Arc<TenantCatalog>,
    current: Option<&str>,
    stmt: &ShowVectorIndexes,
    charset: u16,
) -> Result<LocalAnswer> {
    let tenant = ts.tenant.0;
    let want_db = stmt.db.as_deref().or(current).map(str::to_lowercase);
    let svc = ts.services();
    let records = {
        let mut rec = svc.records.begin(ts.tenant).await?;
        let r = store::graphs(&mut *rec).await?;
        rec.commit().await?;
        r
    };
    let held = crate::engine::vector::manager()
        .map(|m| m.list(Some(tenant)))
        .unwrap_or_default();
    let node_free = crate::engine::vector::manager().map_or(0, |m| {
        let (limit, used) = m.budget();
        limit.saturating_sub(used)
    });
    let mut rows = Vec::new();
    let Some(eng) = catalog::of(cat) else {
        return Ok(LocalAnswer {
            columns: columns(charset),
            rows,
        });
    };
    let mut tables: Vec<_> = eng
        .tables
        .values()
        .filter_map(|p| p.as_ref().as_ref().ok())
        .collect();
    tables.sort_by(|a, b| (a.db.0, &a.name).cmp(&(b.db.0, &b.name)));
    for td in tables {
        if td.name.starts_with("__sprig_") {
            continue;
        }
        let Some(db) = cat.databases.get(td.db) else {
            continue;
        };
        if want_db
            .as_ref()
            .is_some_and(|d| *d != db.name.to_lowercase())
            || stmt.like.as_ref().is_some_and(|p| !like(p, &td.name))
            || !crate::tenant::authz::settings_visible(ts, cat, &db.name, td.db, Some(td.object))
        {
            continue;
        }
        let Ok(object) = u32::try_from(td.object.0) else {
            continue;
        };
        let mine: Vec<_> = held.iter().filter(|x| x.object == object).collect();
        let fig = |name: &str| recall::figure(tenant, object, name);
        let stats = |info: Option<&&crate::engine::vector::auto::IndexInfo>| -> Held {
            match info {
                Some(i) => (
                    [
                        n(i.vectors as u64),
                        (i.dims > 0).then(|| n(i.dims as u64)).flatten(),
                        n(i.m as u64),
                        n(i.bytes as u64),
                    ],
                    (i.dims > 0).then_some((i.vectors as u64, i.dims, i.m)),
                ),
                None => ([None, None, None, None], None),
            }
        };
        let push = |rows: &mut Vec<Vec<Option<Bytes>>>,
                    name: &str,
                    column: &str,
                    distance: &str,
                    origin: &str,
                    state: String,
                    held: Held,
                    ef: Option<Bytes>,
                    planned: Option<(u64, usize, usize)>,
                    reason: Option<Bytes>,
                    since: Option<Bytes>| {
            let f = fig(name);
            let ([vectors, dims, m, bytes], src) = held;
            let src = src.or(planned);
            let today = src.map(|(v, d, m)| memory::estimate(v, d, memory::Repr::today(m)));
            let later = src.map(|(v, d, _)| {
                memory::estimate(v, d, memory::Repr::disk(memory::Codes::Int8, 0))
            });
            rows.push(vec![
                t(&db.name),
                t(&td.name),
                t(name),
                t(column),
                t(distance),
                t(origin),
                t(state),
                vectors,
                dims,
                m,
                ef,
                bytes,
                today.and_then(|e| n(e.resident)),
                today.and_then(|e| n(e.disk)),
                later.and_then(|e| n(e.disk)),
                later.and_then(|e| n(e.resident)),
                later.and_then(|e| n(e.cache)),
                n(node_free),
                f.map(|f| format!("{:.4}", f.recall)).and_then(t),
                f.map(|f| f.samples as u64).and_then(n),
                f.and_then(|f| at(f.at_us)),
                reason,
                since,
            ]);
        };
        for k in &td.vectors {
            let column = td.columns.get(k.col).map_or("", |c| c.name.as_str());
            let distance = match k.distance {
                VecDistance::Cosine => "cosine",
                VecDistance::Euclidean => "euclidean",
            };
            let info = mine.iter().find(|x| x.declared && x.name == k.name);
            let state = info.map_or_else(|| "not built here".to_owned(), |i| i.phase.to_owned());
            let state = if k.ignored {
                format!("{state} (ignored)")
            } else {
                state
            };
            push(
                &mut rows,
                &k.name,
                column,
                distance,
                "declared",
                state,
                stats(info),
                None,
                None,
                None,
                None,
            );
        }
        for r in records.iter().filter(|r| {
            r.db.eq_ignore_ascii_case(&db.name) && r.table.eq_ignore_ascii_case(&td.name)
        }) {
            let info = mine.iter().find(|x| !x.declared && x.name == r.name);
            let state = match (r.state, info) {
                (policy::State::Building, Some(i)) if i.phase == "building" => {
                    "building".to_owned()
                }
                (s, _) => s.name().to_owned(),
            };
            push(
                &mut rows,
                &r.name,
                &r.column,
                &r.metric,
                "automatic",
                state,
                stats(info),
                (r.state == policy::State::Serving)
                    .then(|| n(r.ef))
                    .flatten(),
                Some((
                    r.vectors,
                    usize::try_from(r.dims).unwrap_or(0),
                    usize::try_from(r.m).unwrap_or(16),
                )),
                (!r.reason.is_empty()).then(|| t(&r.reason)).flatten(),
                at(r.since_us),
            );
        }
        for info in mine
            .iter()
            .filter(|x| !x.declared && !records.iter().any(|r| r.name == x.name))
        {
            let distance = match info.metric {
                sprig_vector::Metric::Cosine => "cosine",
                sprig_vector::Metric::Euclidean => "euclidean",
            };
            push(
                &mut rows,
                &info.name,
                &info.column,
                distance,
                "node",
                info.phase.to_owned(),
                stats(Some(info)),
                None,
                None,
                None,
                None,
            );
        }
    }
    Ok(LocalAnswer {
        columns: columns(charset),
        rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_statement_parses() {
        assert!(parse_str("SELECT 1").is_none());
        assert!(parse_str("SHOW SPRIG SETTINGS").is_none());
        assert_eq!(
            parse_str("show sprig vector indexes").and_then(Result::ok),
            Some(ShowVectorIndexes {
                db: None,
                like: None
            })
        );
        assert_eq!(
            parse_str("SHOW SPRIG VECTOR INDEXES FROM `shop` LIKE 'prod%';").and_then(Result::ok),
            Some(ShowVectorIndexes {
                db: Some("shop".into()),
                like: Some("prod%".into())
            })
        );
        assert_eq!(
            parse_str("SHOW SPRIG VECTOR KEYS IN shop").and_then(Result::ok),
            Some(ShowVectorIndexes {
                db: Some("shop".into()),
                like: None
            })
        );
        for bad in [
            "SHOW SPRIG VECTOR",
            "SHOW SPRIG VECTOR TABLES",
            "SHOW SPRIG VECTOR INDEXES FROM",
            "SHOW SPRIG VECTOR INDEXES LIKE prod",
            "SHOW SPRIG VECTOR INDEXES WHERE x = 1",
        ] {
            assert!(matches!(parse_str(bad), Some(Err(_))), "{bad}");
        }
        assert_eq!(columns(33).len(), COLUMNS.len());
        assert!(parse(b"SHOW SPRIG VECTOR INDEXES").is_some());
        assert!(parse(b"  SHOW TABLES").is_none());
    }

    #[test]
    fn like_matches_as_sql_does() {
        assert!(like("prod%", "Product"));
        assert!(like("p_oduct", "product"));
        assert!(like("%", ""));
        assert!(!like("prod", "product"));
        assert!(like("a\\_b", "a_b"));
        assert!(!like("a\\_b", "axb"));
    }
}
