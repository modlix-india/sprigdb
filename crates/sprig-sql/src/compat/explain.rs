//! `EXPLAIN`'s shape on port 3306.
//!
//! MySQL 8.4's traditional `EXPLAIN` has twelve columns: `id`,
//! `select_type`, `table`, `partitions`, `type`, `possible_keys`, `key`,
//! `key_len`, `ref`, `rows`, `filtered`, `Extra`. MariaDB's has ten (no
//! `partitions`, no `filtered`); its `EXPLAIN EXTENDED` adds `filtered`.
//! So on 3306 a traditional `EXPLAIN` of a statement runs as `EXPLAIN
//! EXTENDED` ([`rewrite`]), and the gateway's output sink inserts
//! `partitions` (always `NULL`: SprigDB's tables aren't partitioned the
//! MySQL way) and types `rows` as MySQL does ([`EXPLAIN_EXTENDED_COLUMNS`]).
//! The plans themselves are MariaDB's optimizer's (matching MySQL's plans
//! is a non-goal).
//!
//! `EXPLAIN FORMAT=JSON` passes through: MariaDB's JSON has its own
//! structure (`query_block` with MariaDB's members). `EXPLAIN tbl`
//! (`DESCRIBE`) is [`super::schema::describe_target`]'s.
//!
//! **Tree formats.** `EXPLAIN FORMAT=TREE` runs as MariaDB's
//! `EXPLAIN FORMAT=JSON`, and `EXPLAIN ANALYZE` (with or without
//! `FORMAT=TREE`) as `ANALYZE FORMAT=JSON`, which runs the statement as
//! MySQL's does. The output sink renders the JSON plan as MySQL's tree
//! ([`tree`]): one `EXPLAIN` column, one line per iterator (`-> Table scan
//! on t`, `-> Filter: (cond)`, `-> Nested loop inner join`, `-> Sort: ..`,
//! `-> Limit: n row(s)`, ...), indented four spaces per level. The plan is
//! MariaDB's, and so are the numbers: `cost` is MariaDB's cost unit (not
//! MySQL's), `rows` its estimate, and `actual time` the total of MariaDB's
//! `r_*_time_ms` per loop. MariaDB's JSON names no aggregation, so MySQL's
//! `Group aggregate` lines don't appear.
//!
//! **Remote reads in the tree.** MySQL's tree names no partitions, so by
//! default neither does SprigDB's. A session that sets
//! `@sprig_explain_remote = ON` ([`remote_flag`]) gets SprigDB's own
//! line under each table iterator whose shards are read on other nodes
//! ([`tree_noted`]): `-> Remote read on node 2: shard3, shard5 (pushed:
//! condition)`, the same facts as the JSON form's `remote` member.

use crate::lex::{self, LexOptions, TokenKind};

/// The column names of MariaDB's `EXPLAIN EXTENDED`, in order.
pub const EXPLAIN_EXTENDED_COLUMNS: [&str; 11] = [
    "id",
    "select_type",
    "table",
    "type",
    "possible_keys",
    "key",
    "key_len",
    "ref",
    "rows",
    "filtered",
    "Extra",
];

/// The comment a tree request's JSON form carries, so the engine knows the
/// client asked for a tree (MySQL gives no Note 1003 after one).
pub const TREE_MARK: &str = "/* tree */";

/// Where MySQL's `partitions` column goes.
pub const PARTITIONS_AT: usize = 3;

/// Statements `EXPLAIN` describes.
const EXPLAINABLE: &[&[u8]] = &[
    b"SELECT", b"WITH", b"INSERT", b"UPDATE", b"DELETE", b"REPLACE", b"TABLE", b"VALUES",
];

/// `EXPLAIN [FORMAT = TRADITIONAL] <statement>` as `EXPLAIN EXTENDED
/// <statement>`; `None` for anything else.
#[must_use]
pub fn rewrite(sql: &[u8], opts: &LexOptions) -> Option<Vec<u8>> {
    let head = sql.trim_ascii_start();
    if head.len() < 8 || !head[..7].eq_ignore_ascii_case(b"EXPLAIN") {
        return None;
    }
    let tokens = lex::lex(sql, opts).ok()?;
    let t: Vec<_> = tokens.into_iter().filter(|t| !t.kind.is_trivia()).collect();
    let word = |j: usize, w: &[u8]| {
        t.get(j)
            .is_some_and(|tk| tk.kind == TokenKind::Word && tk.bytes(sql).eq_ignore_ascii_case(w))
    };
    if !word(0, b"EXPLAIN") {
        return None;
    }
    // `EXPLAIN ANALYZE [FORMAT = TREE] stmt`: MariaDB's `ANALYZE
    // FORMAT=JSON stmt`, rendered as a tree by the sink.
    if word(1, b"ANALYZE") {
        let mut stmt = 2;
        if word(2, b"FORMAT") {
            let v = if t.get(3).is_some_and(|tk| tk.bytes(sql) == b"=") {
                4
            } else {
                3
            };
            if !word(v, b"TREE") {
                return None;
            }
            stmt = v + 1;
        }
        let at = t.get(stmt)?.start as usize;
        let mut out = b"ANALYZE FORMAT=JSON ".to_vec();
        out.extend_from_slice(&sql[at..]);
        return Some(out);
    }
    // `FORMAT = TRADITIONAL` is the default: it goes. `FORMAT = TREE` asks
    // MariaDB for JSON.
    let (from, stmt) = if word(1, b"FORMAT") {
        let v = if t.get(2).is_some_and(|tk| tk.bytes(sql) == b"=") {
            3
        } else {
            2
        };
        if word(v, b"TREE") {
            let at = t.get(v + 1)?.start as usize;
            let mut out = sql[..t[0].end as usize].to_vec();
            out.extend_from_slice(b" FORMAT=JSON ");
            out.extend_from_slice(TREE_MARK.as_bytes());
            out.push(b' ');
            out.extend_from_slice(&sql[at..]);
            return Some(out);
        }
        if !word(v, b"TRADITIONAL") {
            return None;
        }
        (t[1].start as usize, v + 1)
    } else {
        (t[0].end as usize, 1)
    };
    let explainable = EXPLAINABLE.iter().any(|w| word(stmt, w))
        || t.get(stmt)
            .is_some_and(|tk| tk.kind == TokenKind::Punct && tk.bytes(sql) == b"(");
    if !explainable {
        return None;
    }
    let to = t[stmt].start as usize;
    let mut out = Vec::with_capacity(sql.len() + 10);
    out.extend_from_slice(&sql[..t[0].end as usize]);
    out.extend_from_slice(b" EXTENDED ");
    out.extend_from_slice(&sql[to..]);
    let _ = from;
    Some(out)
}

/// Whether a resultset's column names are MariaDB's `EXPLAIN EXTENDED`.
#[must_use]
pub fn is_explain_extended<'a>(names: impl IntoIterator<Item = &'a [u8]>) -> bool {
    let mut n = 0;
    for (i, name) in names.into_iter().enumerate() {
        if EXPLAIN_EXTENDED_COLUMNS
            .get(i)
            .is_none_or(|c| c.as_bytes() != name)
        {
            return false;
        }
        n += 1;
    }
    n == EXPLAIN_EXTENDED_COLUMNS.len()
}

/// Whether `names` are MariaDB's `EXPLAIN EXTENDED` columns followed by a
/// last `partitions` column, which the engine adds when a step of the plan
/// reads a split table (its shards, as MySQL lists a partitioned table's
/// partitions read; SE2465). Port 3306 shows it where MySQL's
/// `partitions` is ([`PARTITIONS_AT`]).
pub fn is_explain_extended_with_partitions<'a>(names: impl IntoIterator<Item = &'a [u8]>) -> bool {
    let names: Vec<&[u8]> = names.into_iter().collect();
    names.len() == EXPLAIN_EXTENDED_COLUMNS.len() + 1
        && names.last() == Some(&&b"partitions"[..])
        && is_explain_extended(names[..EXPLAIN_EXTENDED_COLUMNS.len()].iter().copied())
}

/// Which tree a client's `EXPLAIN` asked for: `Some(false)` for `EXPLAIN
/// FORMAT=TREE`, `Some(true)` for `EXPLAIN ANALYZE`; `None` otherwise.
#[must_use]
pub fn tree_request(sql: &[u8], opts: &LexOptions) -> Option<bool> {
    let head = sql.trim_ascii_start();
    if head.len() < 8 || !head[..7].eq_ignore_ascii_case(b"EXPLAIN") {
        return None;
    }
    let tokens = lex::lex(sql, opts).ok()?;
    let t: Vec<_> = tokens.into_iter().filter(|t| !t.kind.is_trivia()).collect();
    let word = |j: usize, w: &[u8]| {
        t.get(j)
            .is_some_and(|tk| tk.kind == TokenKind::Word && tk.bytes(sql).eq_ignore_ascii_case(w))
    };
    if word(1, b"ANALYZE") {
        return Some(true);
    }
    let v = if t.get(2).is_some_and(|tk| tk.bytes(sql) == b"=") {
        3
    } else {
        2
    };
    (word(1, b"FORMAT") && word(v, b"TREE")).then_some(false)
}

/// One iterator of the tree.
struct Node {
    label: String,
    /// `(cost, rows)`.
    est: Option<(f64, f64)>,
    /// `(time per loop in ms, rows, loops)` for `EXPLAIN ANALYZE`.
    actual: Option<(f64, f64, f64)>,
    children: Vec<Node>,
}

impl Node {
    fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            est: None,
            actual: None,
            children: Vec::new(),
        }
    }

    fn with(mut self, child: Node) -> Self {
        self.children.push(child);
        self
    }

    fn render(&self, depth: usize, out: &mut String) {
        use std::fmt::Write as _;
        let _ = write!(out, "{}-> {}", " ".repeat(depth * 4), self.label);
        if let Some((c, r)) = self.est {
            let _ = write!(out, "  (cost={} rows={})", num(c), num(r));
        }
        if let Some((t, r, l)) = self.actual {
            let _ = write!(
                out,
                " (actual time={}..{} rows={} loops={})",
                num(t),
                num(t),
                num(r),
                num(l)
            );
        }
        out.push('\n');
        for c in &self.children {
            c.render(depth + 1, out);
        }
    }
}

/// A number as MySQL's tree prints it: three significant digits, no
/// trailing zeros.
fn num(v: f64) -> String {
    if v == 0.0 || !v.is_finite() {
        return "0".to_owned();
    }
    if v.abs() >= 1000.0 {
        return format!("{v:.0}");
    }
    let mag = v.abs().log10().floor();
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let places = (2.0 - mag).clamp(0.0, 12.0) as usize;
    let s = format!("{v:.places$}");
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_owned()
    } else {
        s
    }
}

/// `db.t.c` as `t.c`; a condition's text unchanged otherwise.
fn short_ref(r: &str) -> &str {
    let parts: Vec<&str> = r.rsplitn(3, '.').collect();
    if parts.len() == 3 {
        let at = r.len() - parts[0].len() - parts[1].len() - 1;
        &r[at..]
    } else {
        r
    }
}

fn f(v: &serde_json::Value, k: &str) -> Option<f64> {
    v.get(k).and_then(serde_json::Value::as_f64)
}

fn st<'a>(v: &'a serde_json::Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(serde_json::Value::as_str)
}

/// MariaDB's `trigcond(x)` and back-quoted names, as MySQL prints a
/// condition.
fn cond(c: &str) -> String {
    let mut c = c.replace('`', "");
    while let Some(i) = c.find("trigcond(") {
        let rest = &c[i + "trigcond(".len()..];
        let mut depth = 1;
        let mut end = None;
        for (j, ch) in rest.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(j);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(e) = end else { break };
        c = format!("{}{}{}", &c[..i], &rest[..e], &rest[e + 1..]);
    }
    format!("({c})")
}

/// Constant tables, read while the statement is prepared: MySQL's line
/// gives the cost as the range `0..0`.
fn fetched_before() -> Node {
    Node::new("Rows fetched before execution  (cost=0..0 rows=1)")
}

/// [`fetched_before`] for const tables `tables`, with SprigDB's
/// remote-read lines of each under it when the note is drawn: a point read
/// on another node is a remote read as a scan is, and `FORMAT=JSON` names it
/// (review20 L8).
fn fetched_before_noted<'a>(tables: impl Iterator<Item = &'a serde_json::Value>, d: Draw) -> Node {
    let mut node = fetched_before();
    if d.remote {
        for t in tables {
            node.children.extend(remote_reads(t));
        }
    }
    node
}

/// How a tree is drawn: `EXPLAIN ANALYZE`'s numbers, and SprigDB's
/// remote-read note ([`tree_noted`]).
#[derive(Clone, Copy)]
struct Draw {
    analyze: bool,
    remote: bool,
}

/// SprigDB's remote-read lines of a table entry: one per node of its
/// `remote.reads`.
fn remote_reads(t: &serde_json::Value) -> Vec<Node> {
    fn strs(v: Option<&serde_json::Value>) -> Vec<&str> {
        v.and_then(serde_json::Value::as_array)
            .map(|a| a.iter().filter_map(serde_json::Value::as_str).collect())
            .unwrap_or_default()
    }
    let Some(remote) = t.get("remote") else {
        return Vec::new();
    };
    let pushed = strs(remote.get("pushed_down"));
    let pushed = if pushed.is_empty() {
        "none".to_owned()
    } else {
        pushed.join(", ")
    };
    remote
        .get("reads")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|r| {
            let node = r.get("node").and_then(serde_json::Value::as_u64)?;
            let parts = strs(r.get("partitions"));
            Some(Node::new(format!(
                "Remote read on node {node}: {} (pushed: {pushed})",
                parts.join(", ")
            )))
        })
        .collect()
}

/// One table access, with its filter on top.
fn table_node(t: &serde_json::Value, d: Draw) -> Node {
    let name = st(t, "table_name").unwrap_or("?").to_owned();
    let key = st(t, "key").unwrap_or("");
    let covering = t.get("using_index").and_then(serde_json::Value::as_bool) == Some(true);
    let cov = if covering { "Covering index" } else { "Index" };
    let lookup = || {
        let parts: Vec<&str> = t
            .get("used_key_parts")
            .and_then(serde_json::Value::as_array)
            .map(|a| a.iter().filter_map(serde_json::Value::as_str).collect())
            .unwrap_or_default();
        let refs: Vec<&str> = t
            .get("ref")
            .and_then(serde_json::Value::as_array)
            .map(|a| a.iter().filter_map(serde_json::Value::as_str).collect())
            .unwrap_or_default();
        let pairs: Vec<String> = parts
            .iter()
            .zip(&refs)
            .map(|(p, r)| format!("{p}={}", short_ref(r)))
            .collect();
        if pairs.is_empty() {
            String::new()
        } else {
            format!(" ({})", pairs.join(", "))
        }
    };
    let label = match st(t, "access_type").unwrap_or("ALL") {
        "ALL" => format!("Table scan on {name}"),
        "index" => format!("{cov} scan on {name} using {key}"),
        "range" => format!("{cov} range scan on {name} using {key}"),
        "ref" | "ref_or_null" => format!("{cov} lookup on {name} using {key}{}", lookup()),
        "eq_ref" => format!(
            "Single-row {} lookup on {name} using {key}{}",
            cov.to_lowercase(),
            lookup()
        ),
        "const" | "system" => format!("Constant row from {name}"),
        "fulltext" => format!("Full-text index search on {name} using {key}"),
        other => format!("Index scan on {name} using {key} ({other})"),
    };
    let label = match st(t, "index_condition") {
        Some(ic) => format!("{label}, with index condition: {}", cond(ic)),
        None => label,
    };
    // MariaDB's numbers, else MySQL's JSON form's (the engine's plans on
    // this port): rows per scan and the cost of the join so far.
    let rows = f(t, "rows")
        .or_else(|| f(t, "rows_examined_per_scan"))
        .unwrap_or(1.0);
    let cost = f(t, "cost")
        .or_else(|| {
            t.get("cost_info")
                .and_then(|c| st(c, "prefix_cost"))
                .and_then(|c| c.parse().ok())
        })
        .unwrap_or(0.0);
    let mut node = Node::new(label);
    node.est = Some((cost, rows));
    if d.analyze {
        node.actual = actual(t);
    }
    if d.remote {
        node.children.extend(remote_reads(t));
    }
    if let Some(m) = t
        .get("materialized")
        .or_else(|| t.get("materialized_from_subquery"))
        .and_then(|m| m.get("query_block"))
    {
        node = node.with(Node::new("Materialize").with(block(m, d)));
    }
    match st(t, "attached_condition") {
        Some(c) => {
            let filtered = f(t, "filtered").unwrap_or(100.0);
            let mut fnode = Node::new(format!("Filter: {}", cond(c)));
            fnode.est = Some((cost, rows * filtered / 100.0));
            if d.analyze {
                fnode.actual = actual(t)
                    .map(|(tm, r, l)| (tm, r * f(t, "r_filtered").unwrap_or(100.0) / 100.0, l));
            }
            fnode.with(node)
        }
        None => node,
    }
}

/// `EXPLAIN ANALYZE`'s numbers of a table: time per loop, rows, loops.
fn actual(t: &serde_json::Value) -> Option<(f64, f64, f64)> {
    let loops = f(t, "r_loops")?;
    let rows = f(t, "r_rows").unwrap_or(0.0);
    let time = f(t, "r_table_time_ms").unwrap_or(0.0) + f(t, "r_other_time_ms").unwrap_or(0.0);
    Some((if loops > 0.0 { time / loops } else { time }, rows, loops))
}

/// One element of a `nested_loop`.
fn access(item: &serde_json::Value, d: Draw) -> Option<(Node, bool, bool)> {
    // (node, a BNL join, the table's condition is a join's trigcond)
    if let Some(t) = item.get("table") {
        let outer = st(t, "attached_condition").is_some_and(|c| c.contains("trigcond("));
        return Some((table_node(t, d), false, outer));
    }
    if let Some(b) = item.get("block-nl-join") {
        let t = b.get("table")?;
        let mut n = table_node(t, d);
        if let Some(c) = st(b, "attached_condition") {
            let outer = c.contains("trigcond(");
            n = Node {
                label: format!("{}{}", if outer { "Left " } else { "Inner " }, cond(c)),
                ..Node::new("")
            }
            .with(Node::new("Hash").with(n));
            return Some((n, true, outer));
        }
        return Some((Node::new("Hash").with(n), true, false));
    }
    if let Some(r) = item.get("read_sorted_file") {
        return access(r, d);
    }
    if let Some(fs) = item.get("filesort") {
        let key = st(fs, "sort_key").unwrap_or("").replace(" desc", " DESC");
        let inner = sorted_input(fs, d)?;
        return Some((Node::new(format!("Sort: {key}")).with(inner), false, false));
    }
    if let Some(tt) = item.get("temporary_table") {
        let inner = sorted_input(tt, d)?;
        return Some((
            Node::new("Table scan on <temporary>").with(Node::new("Temporary table").with(inner)),
            false,
            false,
        ));
    }
    None
}

/// What a `filesort` or `temporary_table` reads.
fn sorted_input(v: &serde_json::Value, d: Draw) -> Option<Node> {
    if let Some(t) = v.get("table") {
        return Some(table_node(t, d));
    }
    if v.get("nested_loop").is_some() {
        return Some(nested(v, d));
    }
    for k in ["temporary_table", "filesort", "read_sorted_file"] {
        if let Some(x) = v.get(k) {
            let wrapped = serde_json::json!({ k: x });
            return access(&wrapped, d).map(|(n, _, _)| n);
        }
    }
    None
}

/// A `nested_loop`: the tables joined left to right.
fn nested(v: &serde_json::Value, d: Draw) -> Node {
    let items = v
        .get("nested_loop")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let all_const = !items.is_empty()
        && items.iter().all(|i| {
            i.get("table")
                .and_then(|t| st(t, "access_type"))
                .is_some_and(|a| a == "const" || a == "system")
        });
    if all_const {
        return fetched_before_noted(items.iter().filter_map(|i| i.get("table")), d);
    }
    let mut acc: Option<Node> = None;
    for item in &items {
        let Some((n, hash, outer)) = access(item, d) else {
            continue;
        };
        acc = Some(match acc {
            None => n,
            Some(left) if hash => {
                // The BNL node carries the condition in its label.
                let (label, rest) = match n.label.split_once(' ') {
                    Some((side, c))
                        if n.label.starts_with("Left ") || n.label.starts_with("Inner ") =>
                    {
                        (format!("{side} hash join {c}"), n.children)
                    }
                    _ => ("Inner hash join".to_owned(), vec![n]),
                };
                let mut j = Node::new(label);
                j.children.push(left);
                j.children.extend(rest);
                j
            }
            Some(left) => {
                let semi = item
                    .get("table")
                    .is_some_and(|t| t.get("first_match").is_some());
                let kind = if semi {
                    "Nested loop semijoin"
                } else if outer {
                    "Nested loop left join"
                } else {
                    "Nested loop inner join"
                };
                Node::new(kind).with(left).with(n)
            }
        });
    }
    acc.unwrap_or_else(|| Node::new("Zero rows (no matching row in const table)"))
}

/// A `query_block`.
fn block(qb: &serde_json::Value, d: Draw) -> Node {
    let mut node = if let Some(u) = qb.get("union_result") {
        let specs = u
            .get("query_specifications")
            .and_then(serde_json::Value::as_array)
            .cloned()
            .unwrap_or_default();
        let dedup = u.get("table_name").is_some();
        let mut m = Node::new(if dedup {
            "Union materialize with deduplication"
        } else {
            "Append"
        });
        for s in &specs {
            if let Some(q) = s.get("query_block") {
                m.children.push(block(q, d));
            }
        }
        if dedup {
            Node::new("Table scan on <union temporary>").with(m)
        } else {
            m
        }
    } else if qb.get("nested_loop").is_some() {
        nested(qb, d)
    } else if let Some(t) = qb.get("table") {
        // MySQL's JSON form names one table without a `nested_loop`.
        if st(t, "access_type").is_some_and(|a| a == "const" || a == "system") {
            fetched_before_noted(std::iter::once(t), d)
        } else {
            table_node(t, d)
        }
    } else if let Some((n, _, _)) = ["filesort", "temporary_table", "read_sorted_file"]
        .iter()
        .find_map(|k| qb.get(*k).map(|x| serde_json::json!({ *k: x })))
        .and_then(|w| access(&w, d))
    {
        n
    } else {
        Node::new(
            st(qb, "message")
                .unwrap_or("Rows fetched before execution")
                .to_owned(),
        )
    };
    if let Some(h) = st(qb, "having_condition") {
        node = Node::new(format!("Filter: {}", cond(h))).with(node);
    }
    if let Some(subs) = qb.get("subqueries").and_then(serde_json::Value::as_array) {
        for s in subs {
            if let Some(q) = s.get("query_block") {
                let id = q
                    .get("select_id")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                node.children.push(
                    Node::new(format!("Select #{id} (subquery in condition; dependent)"))
                        .with(block(q, d)),
                );
            }
        }
    }
    node
}

/// MariaDB's JSON plan as MySQL's tree, with `Limit: n row(s)` on top
/// when the statement `sql` (the client's text) ends with a literal
/// `LIMIT`; `None` when the text isn't a plan.
#[must_use]
pub fn tree(json: &[u8], analyze: bool, limit: Option<u64>) -> Option<String> {
    tree_noted(json, analyze, limit, false)
}

/// [`tree`], with SprigDB's remote-read note when `remote_note` (the
/// session's `@sprig_explain_remote`): under each table iterator whose
/// plan entry has SprigDB's `remote` member, one line per node in the
/// order `reads` lists them, `-> Remote read on node 2: shard3, shard5
/// (pushed: condition)`, naming the shards read on that node's leaders and
/// what travels with those reads (`pushed_down`; `none` when nothing
/// does). Without it the tree is MySQL's, which names no partitions.
#[must_use]
pub fn tree_noted(
    json: &[u8],
    analyze: bool,
    limit: Option<u64>,
    remote_note: bool,
) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(json).ok()?;
    let qb = v.get("query_block")?;
    let d = Draw {
        analyze,
        remote: remote_note,
    };
    let mut root = block(qb, d);
    if let Some(n) = limit {
        root = Node::new(format!("Limit: {n} row(s)")).with(root);
    }
    let mut out = String::new();
    root.render(0, &mut out);
    Some(out)
}

/// The session flag that asks for SprigDB's remote-read note in the tree
/// forms: `SET @sprig_explain_remote = ON`.
pub const EXPLAIN_REMOTE_VAR: &str = "sprig_explain_remote";

/// `SET @sprig_explain_remote = <value>`, alone in its statement: the new
/// value; `None` when the statement doesn't set that variable.
///
/// # Errors
/// 39051 when the variable is set together with others or to something
/// that isn't a boolean literal.
#[must_use]
pub fn remote_flag(
    text: &[u8],
    opts: &LexOptions,
) -> Option<Result<bool, crate::names::NameError>> {
    crate::names::autoindex::flag_named(text, opts, EXPLAIN_REMOTE_VAR)
}

/// The literal row count of the outermost `LIMIT` of `sql`, an `EXPLAIN`.
#[must_use]
pub fn outer_limit(sql: &[u8], opts: &LexOptions) -> Option<u64> {
    let tokens = lex::lex(sql, opts).ok()?;
    let t: Vec<_> = tokens.into_iter().filter(|t| !t.kind.is_trivia()).collect();
    let mut depth = 0i32;
    let mut found = None;
    for (j, tk) in t.iter().enumerate() {
        match tk.kind {
            TokenKind::Punct if tk.bytes(sql) == b"(" => depth += 1,
            TokenKind::Punct if tk.bytes(sql) == b")" => depth -= 1,
            TokenKind::Word if depth == 0 && tk.bytes(sql).eq_ignore_ascii_case(b"LIMIT") => {
                let n = t.get(j + 1)?;
                // `LIMIT off, n` and `LIMIT n OFFSET off`.
                let count = if t.get(j + 2).is_some_and(|c| c.bytes(sql) == b",") {
                    t.get(j + 3)?
                } else {
                    n
                };
                found = std::str::from_utf8(count.bytes(sql)).ok()?.parse().ok();
            }
            _ => {}
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rw(s: &str) -> Option<String> {
        rewrite(s.as_bytes(), &LexOptions::mysql84()).map(|v| String::from_utf8(v).unwrap())
    }

    #[test]
    fn traditional_explains_ask_for_filtered() {
        assert_eq!(
            rw("EXPLAIN SELECT * FROM t").unwrap(),
            "EXPLAIN EXTENDED SELECT * FROM t"
        );
        assert_eq!(
            rw("explain format = traditional update t set a = 1").unwrap(),
            "explain EXTENDED update t set a = 1"
        );
        assert_eq!(
            rw("EXPLAIN (SELECT 1) UNION (SELECT 2)").unwrap(),
            "EXPLAIN EXTENDED (SELECT 1) UNION (SELECT 2)"
        );
        assert_eq!(rw("EXPLAIN FORMAT=JSON SELECT 1"), None);
        assert_eq!(rw("EXPLAIN t"), None);
        assert_eq!(rw("EXPLAIN EXTENDED SELECT 1"), None);
        assert_eq!(rw("SELECT 'EXPLAIN SELECT'"), None);
    }

    #[test]
    fn tree_formats_ask_for_json() {
        assert_eq!(
            rw("EXPLAIN FORMAT=TREE SELECT * FROM t").unwrap(),
            "EXPLAIN FORMAT=JSON /* tree */ SELECT * FROM t"
        );
        assert_eq!(
            rw("explain analyze select 1").unwrap(),
            "ANALYZE FORMAT=JSON select 1"
        );
        assert_eq!(
            rw("EXPLAIN ANALYZE FORMAT = TREE SELECT 1").unwrap(),
            "ANALYZE FORMAT=JSON SELECT 1"
        );
        let o = LexOptions::mysql84();
        assert_eq!(
            tree_request(b"EXPLAIN FORMAT = tree SELECT 1", &o),
            Some(false)
        );
        assert_eq!(tree_request(b"EXPLAIN ANALYZE SELECT 1", &o), Some(true));
        assert_eq!(tree_request(b"EXPLAIN SELECT 1", &o), None);
        assert_eq!(outer_limit(b"EXPLAIN FORMAT=TREE SELECT a FROM t WHERE b IN (SELECT c FROM u LIMIT 9) LIMIT 5, 2", &o), Some(2));
        assert_eq!(outer_limit(b"EXPLAIN SELECT 1", &o), None);
    }

    #[test]
    fn trees_from_mariadb_plans() {
        // Captured from MariaDB 11.8.9.
        let scan = br#"{"query_block":{"select_id":1,"cost":0.00282078,"nested_loop":[{"table":{"table_name":"c","access_type":"range","possible_keys":["PRIMARY"],"key":"PRIMARY","key_length":"4","used_key_parts":["id"],"loops":1,"rows":2,"cost":0.00282078,"filtered":100,"attached_condition":"c.`id` > 1"}}]}}"#;
        assert_eq!(
            tree(scan, false, None).unwrap(),
            "-> Filter: (c.id > 1)  (cost=0.00282 rows=2)\n    -> Index range scan on c using PRIMARY  (cost=0.00282 rows=2)\n"
        );
        let join = br#"{"query_block":{"select_id":1,"cost":0.01801864,"nested_loop":[{"read_sorted_file":{"filesort":{"sort_key":"o.amt desc","table":{"table_name":"o","access_type":"ALL","possible_keys":["kc"],"loops":1,"rows":6,"cost":0.0118328,"filtered":100,"attached_condition":"o.amt > 6 and o.cid is not null"}}}},{"table":{"table_name":"c","access_type":"eq_ref","possible_keys":["PRIMARY"],"key":"PRIMARY","key_length":"4","used_key_parts":["id"],"ref":["acme.o.cid"],"loops":6,"rows":1,"cost":0.00618584,"filtered":100}}]}}"#;
        assert_eq!(
            tree(join, false, Some(2)).unwrap(),
            "-> Limit: 2 row(s)\n    -> Nested loop inner join\n        -> Sort: o.amt DESC\n            -> Filter: (o.amt > 6 and o.cid is not null)  (cost=0.0118 rows=6)\n                -> Table scan on o  (cost=0.0118 rows=6)\n        -> Single-row index lookup on c using PRIMARY (id=o.cid)  (cost=0.00619 rows=1)\n"
        );
        let bnl = br#"{"query_block":{"select_id":1,"nested_loop":[{"table":{"table_name":"c","access_type":"index","key":"kn","loops":1,"rows":3,"cost":0.007,"filtered":100,"using_index":true}},{"block-nl-join":{"table":{"table_name":"o","access_type":"ALL","loops":3,"rows":6,"cost":0.03386,"filtered":100},"buffer_type":"flat","join_type":"BNL","attached_condition":"trigcond(o.amt = c.`id`)"}}]}}"#;
        assert_eq!(
            tree(bnl, false, None).unwrap(),
            "-> Left hash join (o.amt = c.id)\n    -> Covering index scan on c using kn  (cost=0.007 rows=3)\n    -> Hash\n        -> Table scan on o  (cost=0.0339 rows=6)\n"
        );
        let konst = br#"{"query_block":{"select_id":1,"nested_loop":[{"table":{"table_name":"c","access_type":"const","rows":1,"filtered":100}}]}}"#;
        assert_eq!(
            tree(konst, false, None).unwrap(),
            "-> Rows fetched before execution  (cost=0..0 rows=1)\n"
        );
        let analyzed = br#"{"query_optimization":{"r_total_time_ms":0.05},"query_block":{"select_id":1,"cost":0.00282078,"r_loops":1,"nested_loop":[{"table":{"table_name":"c","access_type":"ALL","loops":1,"r_loops":1,"rows":3,"r_rows":3,"cost":0.0028,"r_table_time_ms":0.008,"r_other_time_ms":0.0047,"filtered":100,"r_filtered":66.67,"attached_condition":"c.id > 1"}}]}}"#;
        assert_eq!(
            tree(analyzed, true, None).unwrap(),
            "-> Filter: (c.id > 1)  (cost=0.0028 rows=3) (actual time=0.0127..0.0127 rows=2 loops=1)\n    -> Table scan on c  (cost=0.0028 rows=3) (actual time=0.0127..0.0127 rows=3 loops=1)\n"
        );
        assert!(tree(b"not json", false, None).is_none());
    }

    #[test]
    fn a_tree_names_no_partitions_or_shards() {
        // MySQL 8.4's tree (FORMAT=TREE, EXPLAIN ANALYZE) lists no
        // partitions, not even for `t PARTITION (p1)` (mysql:8.4.11): a
        // plan whose JSON has `partitions` and SprigDB's `remote` draws
        // the same tree as without them.
        let bare = br#"{"query_block":{"select_id":1,"nested_loop":[{"table":{"table_name":"big","access_type":"ALL","loops":1,"rows":2000,"cost":0.3,"filtered":100,"attached_condition":"big.k = 7"}},{"table":{"table_name":"h","access_type":"eq_ref","key":"PRIMARY","used_key_parts":["id"],"ref":["d.big.k"],"loops":2000,"rows":1,"cost":0.5,"filtered":100}}]}}"#;
        let placed = br#"{"query_block":{"select_id":1,"nested_loop":[{"table":{"table_name":"big","partitions":["shard2","shard3","shard4","shard5"],"access_type":"ALL","loops":1,"rows":2000,"cost":0.3,"filtered":100,"attached_condition":"big.k = 7","remote":{"reads":[{"node":2,"partitions":["shard3","shard5"]}],"pushed_down":["condition"]}}},{"table":{"table_name":"h","partitions":["p0","p1","p2","p3"],"access_type":"eq_ref","key":"PRIMARY","used_key_parts":["id"],"ref":["d.big.k"],"loops":2000,"rows":1,"cost":0.5,"filtered":100}}]}}"#;
        for analyze in [false, true] {
            let t = tree(placed, analyze, None).unwrap();
            assert_eq!(t, tree(bare, analyze, None).unwrap());
            assert!(
                !t.contains("shard") && !t.contains("p0") && !t.contains("remote"),
                "{t}"
            );
        }
    }

    /// A join whose split table is read in part on node 2, as SE2465's
    /// JSON shows it, and the same plan without the placement.
    const PLACED: &[u8] = br#"{"query_block":{"select_id":1,"nested_loop":[{"table":{"table_name":"big","partitions":["shard2","shard3","shard4","shard5"],"access_type":"ALL","loops":1,"rows":2000,"cost":0.3,"filtered":100,"attached_condition":"big.k = 7","remote":{"reads":[{"node":2,"partitions":["shard3","shard5"]}],"pushed_down":["condition"]}}},{"table":{"table_name":"h","partitions":["p0","p1","p2","p3"],"access_type":"eq_ref","key":"PRIMARY","used_key_parts":["id"],"ref":["d.big.k"],"loops":2000,"rows":1,"cost":0.5,"filtered":100}}]}}"#;

    #[test]
    fn the_remote_note_names_node_shards_and_what_is_pushed() {
        // SE2513 (c): with the session's flag on, one line under the
        // table's iterator per node its shards are read on.
        assert_eq!(
            tree_noted(PLACED, false, None, true).unwrap(),
            "-> Nested loop inner join\n    -> Filter: (big.k = 7)  (cost=0.3 rows=2000)\n        -> Table scan on big  (cost=0.3 rows=2000)\n            -> Remote read on node 2: shard3, shard5 (pushed: condition)\n    -> Single-row index lookup on h using PRIMARY (id=big.k)  (cost=0.5 rows=1)\n"
        );
        // Two nodes, in the order `reads` lists them; both parts pushed.
        let two = br#"{"query_block":{"select_id":1,"table":{"table_name":"big","partitions":["shard2","shard3","shard4","shard5"],"access_type":"range","key":"PRIMARY","used_key_parts":["id"],"rows":10,"cost":0.01,"filtered":100,"remote":{"reads":[{"node":1,"partitions":["shard2"]},{"node":3,"partitions":["shard4","shard5"]}],"pushed_down":["condition","limit"]}}}}"#;
        assert_eq!(
            tree_noted(two, false, Some(10), true).unwrap(),
            "-> Limit: 10 row(s)\n    -> Index range scan on big using PRIMARY  (cost=0.01 rows=10)\n        -> Remote read on node 1: shard2 (pushed: condition, limit)\n        -> Remote read on node 3: shard4, shard5 (pushed: condition, limit)\n"
        );
        // Nothing pushed: an empty or a missing `pushed_down`.
        for remote in [
            r#"{"reads":[{"node":2,"partitions":["shard3"]}],"pushed_down":[]}"#,
            r#"{"reads":[{"node":2,"partitions":["shard3"]}]}"#,
        ] {
            let plan = format!(
                r#"{{"query_block":{{"select_id":1,"table":{{"table_name":"big","access_type":"ALL","rows":5,"cost":0.1,"remote":{remote}}}}}}}"#
            );
            assert_eq!(
                tree_noted(plan.as_bytes(), false, None, true).unwrap(),
                "-> Table scan on big  (cost=0.1 rows=5)\n    -> Remote read on node 2: shard3 (pushed: none)\n",
                "{remote}"
            );
        }
        // A table without `remote` (all its shards read here, or not
        // split) gets no line.
        let t = tree_noted(PLACED, false, None, true).unwrap();
        assert_eq!(t.matches("Remote read").count(), 1, "{t}");
    }

    #[test]
    fn without_the_flag_the_tree_is_mysqls() {
        // The default: byte for byte the tree drawn before the note
        // existed, for both tree forms.
        for analyze in [false, true] {
            assert_eq!(
                tree_noted(PLACED, analyze, None, false),
                tree(PLACED, analyze, None)
            );
            assert_eq!(
                tree_noted(PLACED, analyze, Some(3), false),
                tree(PLACED, analyze, Some(3))
            );
        }
        assert!(tree_noted(b"not json", false, None, true).is_none());
    }

    #[test]
    fn explain_analyze_carries_the_same_note() {
        let bare = br#"{"query_block":{"select_id":1,"r_loops":1,"nested_loop":[{"table":{"table_name":"big","access_type":"ALL","loops":1,"r_loops":1,"rows":3,"r_rows":3,"cost":0.0028,"r_table_time_ms":0.008,"r_other_time_ms":0.0047,"filtered":100,"r_filtered":66.67,"attached_condition":"big.k = 7"}}]}}"#;
        let placed = br#"{"query_block":{"select_id":1,"r_loops":1,"nested_loop":[{"table":{"table_name":"big","partitions":["shard2","shard3"],"access_type":"ALL","loops":1,"r_loops":1,"rows":3,"r_rows":3,"cost":0.0028,"r_table_time_ms":0.008,"r_other_time_ms":0.0047,"filtered":100,"r_filtered":66.67,"attached_condition":"big.k = 7","remote":{"reads":[{"node":2,"partitions":["shard3"]}],"pushed_down":["condition"]}}}]}}"#;
        assert_eq!(
            tree_noted(placed, true, None, true).unwrap(),
            "-> Filter: (big.k = 7)  (cost=0.0028 rows=3) (actual time=0.0127..0.0127 rows=2 loops=1)\n    -> Table scan on big  (cost=0.0028 rows=3) (actual time=0.0127..0.0127 rows=3 loops=1)\n        -> Remote read on node 2: shard3 (pushed: condition)\n"
        );
        assert_eq!(
            tree_noted(placed, true, None, false).unwrap(),
            tree(bare, true, None).unwrap()
        );
    }

    /// review20 L8: a point read on a unique key (`const`) on another node
    /// is noted as a scan is, one level under "Rows fetched before
    /// execution", as `FORMAT=JSON` names it; an all-const join notes each
    /// table's reads. With the note off, MySQL's tree.
    #[test]
    fn a_const_read_elsewhere_is_noted_under_the_rows_fetched_before() {
        let one = br#"{"query_block":{"select_id":1,"table":{"table_name":"big","partitions":["shard3"],"access_type":"const","key":"PRIMARY","rows":1,"cost":0,"filtered":100,"remote":{"reads":[{"node":2,"partitions":["shard3"]}]}}}}"#;
        assert_eq!(
            tree_noted(one, false, None, true).unwrap(),
            "-> Rows fetched before execution  (cost=0..0 rows=1)\n    -> Remote read on node 2: shard3 (pushed: none)\n"
        );
        assert_eq!(
            tree_noted(one, false, None, false).unwrap(),
            tree(one, false, None).unwrap()
        );
        assert_eq!(
            tree(one, false, None).unwrap(),
            "-> Rows fetched before execution  (cost=0..0 rows=1)\n"
        );
        let join = br#"{"query_block":{"select_id":1,"nested_loop":[{"table":{"table_name":"big","partitions":["shard3"],"access_type":"const","rows":1,"cost":0,"remote":{"reads":[{"node":2,"partitions":["shard3"]}]}}},{"table":{"table_name":"small","access_type":"const","rows":1,"cost":0}},{"table":{"table_name":"h","partitions":["shard5"],"access_type":"system","rows":1,"cost":0,"remote":{"reads":[{"node":3,"partitions":["shard5"]}]}}}]}}"#;
        assert_eq!(
            tree_noted(join, false, None, true).unwrap(),
            "-> Rows fetched before execution  (cost=0..0 rows=1)\n    -> Remote read on node 2: shard3 (pushed: none)\n    -> Remote read on node 3: shard5 (pushed: none)\n"
        );
        assert_eq!(
            tree_noted(join, false, None, false).unwrap(),
            tree(join, false, None).unwrap()
        );
    }

    #[test]
    fn the_session_flag_is_read_as_auto_indexes_is() {
        let o = LexOptions::mysql84();
        let f = |s: &str| remote_flag(s.as_bytes(), &o);
        for (sql, v) in [
            ("SET @sprig_explain_remote = ON", true),
            ("set @SPRIG_EXPLAIN_REMOTE := 1", true),
            ("SET @`sprig_explain_remote` = TRUE;", true),
            ("SET @sprig_explain_remote = 'on'", true),
            ("SET @sprig_explain_remote = OFF", false),
            ("SET @sprig_explain_remote = 0", false),
            ("SET @'sprig_explain_remote' = FALSE", false),
        ] {
            assert_eq!(f(sql).unwrap().unwrap(), v, "{sql}");
        }
        for sql in [
            "SET @sprig_show_auto_indexes = 1",
            "SELECT @sprig_explain_remote",
            "SET sql_mode = ''",
            "EXPLAIN FORMAT=TREE SELECT 1",
        ] {
            assert!(f(sql).is_none(), "{sql}");
        }
        for sql in [
            "SET @a = 1, @sprig_explain_remote = 1",
            "SET @sprig_explain_remote = 2",
            "SET @sprig_explain_remote = @x",
        ] {
            assert_eq!(f(sql).unwrap().unwrap_err().errno(), 39051, "{sql}");
        }
    }

    #[test]
    fn explain_columns_are_recognised() {
        let names: Vec<&[u8]> = EXPLAIN_EXTENDED_COLUMNS
            .iter()
            .map(|s| s.as_bytes())
            .collect();
        assert!(is_explain_extended(names.clone()));
        assert!(!is_explain_extended(names[..10].to_vec()));
        // A split table's shards come as a last `partitions` column.
        assert!(!is_explain_extended_with_partitions(names.clone()));
        let mut with = names.clone();
        with.push(b"partitions");
        assert!(is_explain_extended_with_partitions(with.clone()));
        assert!(!is_explain_extended(with.clone()));
        with.pop();
        with.push(b"partition");
        assert!(!is_explain_extended_with_partitions(with));
    }
}
