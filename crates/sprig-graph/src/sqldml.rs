//! Writes to native graphs in SQL (SDSQL, SE1819; SE1930–SE1932): the
//! statements as text, the Cypher each one runs, and the check that the
//! Cypher is only that.
//!
//! ```text
//! INSERT INTO GRAPH [db.]g <pattern> [, <pattern> ...]          [FROM <sources> [WHERE <cond>]] [RETURNING <items>]
//! MERGE INTO GRAPH [db.]g <pattern> [ON CREATE SET <items>] [ON MATCH SET <items>]
//!                                                               [FROM <sources> [WHERE <cond>]] [RETURNING <items>]
//! UPDATE GRAPH [db.]g SET <items> [REMOVE <items>] | REMOVE <items>
//!                                                                FROM <sources> [WHERE <cond>]  [RETURNING <items>]
//! [DETACH] DELETE <vars> FROM GRAPH [db.]g                            <sources> [WHERE <cond>]  [RETURNING <items>]
//!
//! <sources> := <source> [[,] <source> ...]
//! <source>  := [OPTIONAL] MATCH <pattern> [, <pattern> ...]          (GRAPH_TABLE's MATCH)
//!            | ( <SQL query> ) [AS] <alias>                          (each row bound to <alias>, a map)
//! ```
//!
//! Patterns, items, conditions and expressions are `GRAPH_TABLE`'s
//! (Cypher's, with GQL's `IS` labels). A statement becomes one Cypher
//! statement for the executor Bolt uses: each SQL source an `UNWIND` of its
//! rows (a parameter), each `MATCH` source itself, the `WHERE` on the last
//! `MATCH` (else `WITH * WHERE`), then `CREATE`, `MERGE`, `SET`/`REMOVE` or
//! `[DETACH] DELETE`, then `RETURN` for `RETURNING`. The parsed Cypher must
//! have exactly those clauses ([`GraphDml::check`]), so no other Cypher
//! (procedure calls, subquery clauses, index commands, more clauses
//! smuggled into an expression) runs through the SQL port.
//!
//! SQL strings may double their quotes (`'it''s'`); they become Cypher's
//! escapes. SQL comments (`-- `, `#`, `/* */`) are dropped.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use sprig_common::{Result, SprigCode, SprigError};

use crate::ast::{Clause, Explain, Query};
use crate::value::Value;

/// Which statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmlKind {
    /// `INSERT INTO GRAPH`.
    Insert,
    /// `MERGE INTO GRAPH`.
    Merge,
    /// `UPDATE GRAPH`.
    Update,
    /// `[DETACH] DELETE ... FROM GRAPH`.
    Delete {
        /// `DETACH`.
        detach: bool,
    },
}

/// A row source of a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// `[OPTIONAL] MATCH ...`: its Cypher text.
    Match {
        /// `OPTIONAL MATCH`.
        optional: bool,
        /// The clause, as written (comments dropped, strings normalized).
        text: String,
    },
    /// `( <SQL query> ) [AS] alias`.
    Sql {
        /// The query, as written.
        query: String,
        /// The variable each row is bound to.
        alias: String,
        /// The Cypher parameter its rows are passed as.
        param: String,
        /// Byte range of the query (inside the parentheses) in the
        /// statement.
        span: (usize, usize),
    },
}

/// One clause kind the Cypher must have, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    Unwind,
    Match(bool),
    With,
    Create,
    Merge,
    Set,
    Remove,
    Delete(bool),
    Return,
}

/// A graph write in SQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphDml {
    /// Which statement.
    pub kind: DmlKind,
    /// The database, when the graph name is qualified.
    pub db: Option<String>,
    /// The graph.
    pub graph: String,
    /// Its row sources, in order.
    pub sources: Vec<Source>,
    /// The Cypher it runs (SQL sources as `$` parameters).
    pub cypher: String,
    /// `RETURNING`: the statement answers rows.
    pub returning: bool,
    shape: Vec<Shape>,
}

/// Words that can't be a graph's name after `INSERT INTO GRAPH` (they make
/// it an `INSERT` into a table named `graph`).
const NOT_NAMES: &[&str] = &[
    "SELECT",
    "VALUES",
    "VALUE",
    "SET",
    "PARTITION",
    "WITH",
    "TABLE",
    "AS",
    "DEFAULT",
    "ON",
    "WHERE",
    "JOIN",
    "LEFT",
    "INNER",
    "ORDER",
    "LIMIT",
];

/// Words that start an SQL query in parentheses.
const SQL_STARTS: &[&str] = &["SELECT", "WITH", "VALUES", "TABLE"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum K {
    Word,
    /// `'...'` or `"..."`.
    Str,
    /// `` `...` ``.
    Ident,
    Punct(u8),
}

#[derive(Debug, Clone, Copy)]
struct Tok {
    kind: K,
    start: usize,
    end: usize,
    /// Bracket depth before the token.
    depth: i32,
}

fn syntax(m: impl Into<String>) -> SprigError {
    SprigError::new(SprigCode::GraphSyntax, m.into())
}

/// `s` with SQL comments blanked (same byte offsets).
fn blank_comments(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = b.to_vec();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"' | b'`') => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\\' && q != b'`' {
                        i += 2;
                        continue;
                    }
                    if b[i] == q {
                        if b.get(i + 1) == Some(&q) {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            b'#' => {
                while i < b.len() && b[i] != b'\n' {
                    out[i] = b' ';
                    i += 1;
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-')
                && b.get(i + 2).is_none_or(u8::is_ascii_whitespace) =>
            {
                while i < b.len() && b[i] != b'\n' {
                    out[i] = b' ';
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let start = i;
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                let end = (i + 2).min(b.len());
                for c in &mut out[start..end] {
                    // Keep UTF-8 valid: blank whole bytes only.
                    *c = b' ';
                }
                i = end;
            }
            _ => i += 1,
        }
    }
    // Only ASCII bytes of comments were replaced by spaces, and comments
    // hold whole characters, so this stays UTF-8.
    String::from_utf8(out).unwrap_or_else(|_| s.to_owned())
}

fn lex(s: &str) -> Result<Vec<Tok>> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let start = i;
        let kind = match c {
            q @ (b'\'' | b'"' | b'`') => {
                i += 1;
                let mut closed = false;
                while i < b.len() {
                    if b[i] == b'\\' && q != b'`' {
                        i += 2;
                        continue;
                    }
                    if b[i] == q {
                        if b.get(i + 1) == Some(&q) {
                            i += 2;
                            continue;
                        }
                        closed = true;
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                if !closed {
                    return Err(syntax("an unclosed quote"));
                }
                if q == b'`' { K::Ident } else { K::Str }
            }
            c if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80 => {
                while i < b.len()
                    && (b[i].is_ascii_alphanumeric()
                        || b[i] == b'_'
                        || b[i] == b'$'
                        || b[i] >= 0x80)
                {
                    i += 1;
                }
                K::Word
            }
            c => {
                i += 1;
                K::Punct(c)
            }
        };
        let d = depth;
        match kind {
            K::Punct(b'(' | b'[' | b'{') => depth += 1,
            K::Punct(b')' | b']' | b'}') => {
                depth -= 1;
                if depth < 0 {
                    return Err(syntax("an unbalanced bracket"));
                }
            }
            _ => {}
        }
        out.push(Tok {
            kind,
            start,
            end: i,
            depth: d,
        });
    }
    if depth != 0 {
        return Err(syntax("an unbalanced bracket"));
    }
    Ok(out)
}

/// The statement's tokens and text.
struct Text<'a> {
    s: &'a str,
    t: Vec<Tok>,
}

impl Text<'_> {
    fn word(&self, i: usize, w: &str) -> bool {
        self.t
            .get(i)
            .is_some_and(|t| t.kind == K::Word && self.s[t.start..t.end].eq_ignore_ascii_case(w))
    }

    fn punct(&self, i: usize, c: u8) -> bool {
        self.t.get(i).is_some_and(|t| t.kind == K::Punct(c))
    }

    fn top(&self, i: usize) -> bool {
        self.t.get(i).is_some_and(|t| t.depth == 0)
    }

    /// Whether word `w` at `i` is a keyword of the statement: at the top
    /// level, and not a property key or a label (`p.from`, `p:Match`).
    fn kw(&self, i: usize, w: &str) -> bool {
        self.top(i)
            && self.word(i, w)
            && !(i > 0 && (self.punct(i - 1, b'.') || self.punct(i - 1, b':')))
    }

    /// The first keyword `w` in `from..to`.
    fn find(&self, from: usize, to: usize, w: &str) -> Option<usize> {
        (from..to).find(|&i| self.kw(i, w))
    }

    /// The first keyword of `ws` in `from..to`.
    fn find_any(&self, from: usize, to: usize, ws: &[&str]) -> Option<usize> {
        (from..to).find(|&i| ws.iter().any(|w| self.kw(i, w)))
    }

    /// Tokens `from..to` as text, strings in Cypher's form.
    fn render(&self, from: usize, to: usize) -> String {
        let mut o = String::new();
        let mut last: Option<usize> = None;
        for t in &self.t[from..to.min(self.t.len())] {
            if let Some(e) = last
                && e < t.start
            {
                o.push(' ');
            }
            let text = &self.s[t.start..t.end];
            if t.kind == K::Str {
                o.push_str(&cypher_string_of(text));
            } else {
                o.push_str(text);
            }
            last = Some(t.end);
        }
        o
    }

    /// `[db.]name` at `i`: (db, name, the index after it).
    fn name(&self, i: usize) -> Option<(Option<String>, String, usize)> {
        let part = |k: usize| -> Option<String> {
            let t = self.t.get(k)?;
            let text = &self.s[t.start..t.end];
            match t.kind {
                K::Word => Some(text.to_owned()),
                K::Ident => Some(text[1..text.len() - 1].replace("``", "`")),
                _ => None,
            }
        };
        let first = part(i)?;
        if self.punct(i + 1, b'.') {
            let second = part(i + 2)?;
            Some((Some(first), second, i + 3))
        } else {
            Some((None, first, i + 1))
        }
    }

    /// Whether a `(` at `i` opens an SQL query.
    fn sql_open(&self, i: usize) -> bool {
        self.punct(i, b'(') && SQL_STARTS.iter().any(|w| self.word(i + 1, w))
    }

    /// The index of the token closing the bracket opened at `i`.
    fn close(&self, i: usize) -> Option<usize> {
        let d = self.t.get(i)?.depth;
        (i + 1..self.t.len()).find(|&k| {
            self.t[k].depth == d + 1 && matches!(self.t[k].kind, K::Punct(b')' | b']' | b'}'))
        })
    }
}

/// A quoted SQL or Cypher string (`'...'` / `"..."`) in Cypher's form:
/// doubled quotes become backslash escapes.
fn cypher_string_of(text: &str) -> String {
    let q = text.as_bytes()[0] as char;
    let inner = &text[1..text.len() - 1];
    let doubled = format!("{q}{q}");
    if !inner.contains(&doubled) {
        return text.to_owned();
    }
    let mut o = String::with_capacity(text.len());
    o.push(q);
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            o.push(c);
            if let Some(n) = chars.next() {
                o.push(n);
            }
        } else if c == q && chars.peek() == Some(&q) {
            chars.next();
            o.push('\\');
            o.push(q);
        } else {
            o.push(c);
        }
    }
    o.push(q);
    o
}

/// Whether `sql` may be a graph write (a cheap look before parsing, made
/// for every statement): it starts with `INSERT`, `MERGE`, `UPDATE`,
/// `DELETE` or `DETACH` (after spaces and comments), and says `GRAPH` in
/// its first 4 KiB.
#[must_use]
pub fn mentions(sql: &str) -> bool {
    let mut b = sql.as_bytes();
    loop {
        let t = b.trim_ascii_start();
        if let Some(rest) = t.strip_prefix(b"/*") {
            match rest.windows(2).position(|w| w == b"*/") {
                Some(i) => b = &rest[i + 2..],
                None => return false,
            }
        } else if t.starts_with(b"#") || t.starts_with(b"-- ") || t.starts_with(b"--\n") {
            match t.iter().position(|c| *c == b'\n') {
                Some(i) => b = &t[i + 1..],
                None => return false,
            }
        } else {
            b = t;
            break;
        }
    }
    let verb = b
        .iter()
        .position(|c| !c.is_ascii_alphabetic())
        .map_or(b, |i| &b[..i]);
    ["INSERT", "MERGE", "UPDATE", "DELETE", "DETACH"]
        .iter()
        .any(|v| verb.eq_ignore_ascii_case(v.as_bytes()))
        && b[..b.len().min(4096)]
            .windows(5)
            .any(|w| w.eq_ignore_ascii_case(b"graph"))
}

/// Parses `sql`: `None` when it isn't a graph write (it may be an SQL
/// statement on a table named `graph`), an error when it is one but
/// malformed.
#[must_use]
pub fn parse(sql: &str) -> Option<Result<GraphDml>> {
    if !mentions(sql) {
        return None;
    }
    let clean = blank_comments(sql);
    let Ok(t) = lex(&clean) else {
        return None;
    };
    let mut x = Text { s: &clean, t };
    // A trailing `;`.
    while x.t.last().is_some_and(|t| t.kind == K::Punct(b';')) {
        x.t.pop();
    }
    head(&x).map(|h| body(&x, h))
}

/// What the head names: the kind, the graph, where the body starts, and
/// for `DELETE` the variables' token range.
struct Head {
    kind: DmlKind,
    db: Option<String>,
    graph: String,
    body: usize,
    vars: (usize, usize),
}

fn head(x: &Text<'_>) -> Option<Head> {
    let named = |i: usize| -> Option<(Option<String>, String, usize)> {
        let (db, name, next) = x.name(i)?;
        if x.t[i].kind == K::Word && NOT_NAMES.iter().any(|w| name.eq_ignore_ascii_case(w)) {
            return None;
        }
        Some((db, name, next))
    };
    if (x.word(0, "INSERT") || x.word(0, "MERGE")) && x.word(1, "INTO") && x.word(2, "GRAPH") {
        let (db, graph, next) = named(3)?;
        // A pattern follows: a node, `(`.
        if !x.punct(next, b'(') || x.sql_open(next) {
            return None;
        }
        let kind = if x.word(0, "INSERT") {
            DmlKind::Insert
        } else {
            DmlKind::Merge
        };
        return Some(Head {
            kind,
            db,
            graph,
            body: next,
            vars: (0, 0),
        });
    }
    if x.word(0, "UPDATE") && x.word(1, "GRAPH") {
        let (db, graph, next) = named(2)?;
        if !(x.word(next, "SET") || x.word(next, "REMOVE")) {
            return None;
        }
        // `UPDATE graph g SET ...` on a table named `graph` has no `FROM`
        // with a graph source.
        let from = x.find(next, x.t.len(), "FROM")?;
        if !source_start(x, from + 1) {
            return None;
        }
        return Some(Head {
            kind: DmlKind::Update,
            db,
            graph,
            body: next,
            vars: (0, 0),
        });
    }
    let (detach, del) = if x.word(0, "DETACH") && x.word(1, "DELETE") {
        (true, 1)
    } else if x.word(0, "DELETE") {
        (false, 0)
    } else {
        return None;
    };
    let from = x.find(del + 1, x.t.len(), "FROM")?;
    if from == del + 1 || !x.word(from + 1, "GRAPH") {
        return None;
    }
    let (db, graph, next) = x.name(from + 2)?;
    if !source_start(x, next) {
        return None;
    }
    Some(Head {
        kind: DmlKind::Delete { detach },
        db,
        graph,
        body: next,
        vars: (del + 1, from),
    })
}

/// Whether a source starts at `i`.
fn source_start(x: &Text<'_>, i: usize) -> bool {
    x.kw(i, "MATCH") || (x.kw(i, "OPTIONAL") && x.word(i + 1, "MATCH")) || x.sql_open(i)
}

/// The sources in `from..to` and the `WHERE` after them.
fn sources(x: &Text<'_>, from: usize, to: usize) -> Result<(Vec<Source>, Option<String>)> {
    let w = x.find(from, to, "WHERE");
    let end = w.unwrap_or(to);
    let cond = w.map(|w| x.render(w + 1, to));
    if cond.as_deref().is_some_and(str::is_empty) {
        return Err(syntax("WHERE needs a condition"));
    }
    let mut out = Vec::new();
    let mut i = from;
    let mut n_sql = 0;
    while i < end {
        if x.punct(i, b',') && x.top(i) {
            i += 1;
            continue;
        }
        if x.sql_open(i) && x.top(i) {
            let close = x.close(i).ok_or_else(|| syntax("an unclosed SQL query"))?;
            // One query: no `;`, and a `WITH` that ends in a `SELECT`.
            let inner = i + 1..close;
            if inner.clone().any(|k| x.punct(k, b';'))
                || (x.word(i + 1, "WITH")
                    && inner.clone().any(|k| {
                        x.t[k].depth == x.t[i].depth + 1
                            && ["INSERT", "UPDATE", "DELETE", "REPLACE"]
                                .iter()
                                .any(|w| x.word(k, w))
                    }))
            {
                return Err(syntax("an SQL source is one query that returns rows"));
            }
            let span = (x.t[i + 1].start, x.t[close].start);
            let mut k = close + 1;
            if x.word(k, "AS") {
                k += 1;
            }
            let alias = match x.name(k) {
                Some((None, a, next))
                    if k < end
                        && next <= end
                        && !["MATCH", "OPTIONAL", "WHERE"]
                            .iter()
                            .any(|w| a.eq_ignore_ascii_case(w)) =>
                {
                    k = next;
                    a
                }
                _ => {
                    return Err(syntax(
                        "an SQL query as a source needs a name: ( SELECT ... ) AS name",
                    ));
                }
            };
            out.push(Source::Sql {
                query: x.s[span.0..span.1].trim().to_owned(),
                alias,
                param: format!("__sql{n_sql}"),
                span,
            });
            n_sql += 1;
            i = k;
            continue;
        }
        let optional = x.kw(i, "OPTIONAL") && x.word(i + 1, "MATCH");
        if !(optional || x.kw(i, "MATCH")) {
            return Err(syntax(
                "a source is [OPTIONAL] MATCH <pattern> or ( <SQL query> ) AS name",
            ));
        }
        let first = if optional { i + 2 } else { i + 1 };
        // Up to the next source.
        let mut k = first;
        while k < end {
            if x.top(k) && (source_start(x, k) || (x.punct(k, b',') && source_start(x, k + 1))) {
                break;
            }
            k += 1;
        }
        if k == first {
            return Err(syntax("MATCH needs a pattern"));
        }
        out.push(Source::Match {
            optional,
            text: x.render(i, k),
        });
        i = k;
    }
    if out.is_empty() {
        return Err(syntax("FROM needs a source"));
    }
    Ok((out, cond))
}

#[allow(clippy::too_many_lines)] // one arm per statement
fn body(x: &Text<'_>, h: Head) -> Result<GraphDml> {
    let n = x.t.len();
    let ret = x.find(h.body, n, "RETURNING");
    let stop = ret.unwrap_or(n);
    let returning = ret.map(|r| x.render(r + 1, n));
    if returning.as_deref().is_some_and(str::is_empty) {
        return Err(syntax("RETURNING needs items"));
    }
    let mut shape = Vec::new();
    let mut action = String::new();
    let (srcs, cond) = match h.kind {
        DmlKind::Insert | DmlKind::Merge => {
            let from = x.find(h.body, stop, "FROM");
            let pat_end = if h.kind == DmlKind::Merge {
                x.find_any(h.body, from.unwrap_or(stop), &["ON"])
                    .unwrap_or(from.unwrap_or(stop))
            } else {
                from.unwrap_or(stop)
            };
            let pattern = x.render(h.body, pat_end);
            if pattern.is_empty() {
                return Err(syntax("the statement needs a pattern"));
            }
            if h.kind == DmlKind::Insert {
                action = format!("CREATE {pattern}");
                shape.push(Shape::Create);
            } else {
                action = format!("MERGE {pattern}");
                shape.push(Shape::Merge);
                // ON CREATE SET ... / ON MATCH SET ..., either order.
                let ons_end = from.unwrap_or(stop);
                let mut i = pat_end;
                while i < ons_end {
                    if !(x.word(i, "ON")
                        && (x.word(i + 1, "CREATE") || x.word(i + 1, "MATCH"))
                        && x.word(i + 2, "SET"))
                    {
                        return Err(syntax("MERGE takes ON CREATE SET and ON MATCH SET"));
                    }
                    let next = x.find(i + 3, ons_end, "ON").unwrap_or(ons_end);
                    let items = x.render(i + 3, next);
                    if items.is_empty() {
                        return Err(syntax("SET needs items"));
                    }
                    action.push(' ');
                    action.push_str(&x.render(i, i + 3));
                    action.push(' ');
                    action.push_str(&items);
                    i = next;
                }
            }
            match from {
                Some(f) => sources(x, f + 1, stop)?,
                None => (Vec::new(), None),
            }
        }
        DmlKind::Update => {
            let from = x
                .find(h.body, stop, "FROM")
                .ok_or_else(|| syntax("UPDATE GRAPH needs FROM <sources>"))?;
            let rem = x.find(h.body, from, "REMOVE");
            if x.word(h.body, "SET") {
                let items = x.render(h.body + 1, rem.unwrap_or(from));
                if items.is_empty() {
                    return Err(syntax("SET needs items"));
                }
                action = format!("SET {items}");
                shape.push(Shape::Set);
            }
            if let Some(r) = rem {
                let items = x.render(r + 1, from);
                if items.is_empty() {
                    return Err(syntax("REMOVE needs items"));
                }
                if !action.is_empty() {
                    action.push(' ');
                }
                let _ = write!(action, "REMOVE {items}");
                shape.push(Shape::Remove);
            }
            sources(x, from + 1, stop)?
        }
        DmlKind::Delete { detach } => {
            let vars = x.render(h.vars.0, h.vars.1);
            if vars.is_empty() {
                return Err(syntax("DELETE needs the variables to delete"));
            }
            action = format!("{}DELETE {vars}", if detach { "DETACH " } else { "" });
            shape.push(Shape::Delete(detach));
            sources(x, h.body, stop)?
        }
    };
    // Sources, the condition, the action, RETURN.
    let mut c = String::new();
    let mut front = Vec::new();
    for s in &srcs {
        if !c.is_empty() {
            c.push(' ');
        }
        match s {
            Source::Match { optional, text } => {
                c.push_str(text);
                front.push(Shape::Match(*optional));
            }
            Source::Sql { alias, param, .. } => {
                let _ = write!(c, "UNWIND ${param} AS `{}`", alias.replace('`', "``"));
                front.push(Shape::Unwind);
            }
        }
    }
    if let Some(cond) = &cond {
        if matches!(
            srcs.last(),
            Some(Source::Match {
                optional: false,
                ..
            })
        ) {
            let _ = write!(c, " WHERE {cond}");
        } else {
            let _ = write!(c, " WITH * WHERE {cond}");
            front.push(Shape::With);
        }
    }
    if !c.is_empty() {
        c.push(' ');
    }
    c.push_str(&action);
    front.extend(shape);
    if let Some(r) = &returning {
        let _ = write!(c, " RETURN {r}");
        front.push(Shape::Return);
    }
    Ok(GraphDml {
        kind: h.kind,
        db: h.db,
        graph: h.graph,
        sources: srcs,
        cypher: c,
        returning: returning.is_some(),
        shape: front,
    })
}

impl GraphDml {
    /// 39900 unless `q`, the parsed [`GraphDml::cypher`], is exactly the
    /// statement's clauses: Cypher written into a pattern, an item or a
    /// condition can't add a clause.
    ///
    /// # Errors
    /// 39900.
    pub fn check(&self, q: &Query) -> Result<()> {
        let bad = || {
            syntax(
                "a graph statement in SQL takes patterns, items and conditions, not Cypher clauses",
            )
        };
        if q.explain != Explain::None || q.parts.len() != 1 || !q.union_all.is_empty() {
            return Err(bad());
        }
        let got: Vec<Shape> = q.parts[0]
            .clauses
            .iter()
            .map(|c| match c {
                Clause::Unwind { .. } => Some(Shape::Unwind),
                Clause::Match { optional, .. } => Some(Shape::Match(*optional)),
                Clause::With(_) => Some(Shape::With),
                Clause::Create(_) => Some(Shape::Create),
                Clause::Merge { .. } => Some(Shape::Merge),
                Clause::Set(_) => Some(Shape::Set),
                Clause::Remove(_) => Some(Shape::Remove),
                Clause::Delete { detach, .. } => Some(Shape::Delete(*detach)),
                Clause::Return(_) => Some(Shape::Return),
                Clause::Subquery { .. }
                | Clause::Foreach { .. }
                | Clause::Schema(_)
                | Clause::Call { .. } => None,
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(bad)?;
        if got != self.shape {
            return Err(bad());
        }
        Ok(())
    }

    /// The SQL queries of the sources, with their parameter names.
    pub fn sql_sources(&self) -> impl Iterator<Item = (&str, &str)> {
        self.sources.iter().filter_map(|s| match s {
            Source::Sql { query, param, .. } => Some((query.as_str(), param.as_str())),
            Source::Match { .. } => None,
        })
    }
}

/// `sql` (a graph write) with each `?` replaced by its value: `sql_lits[i]`
/// inside an SQL source's query, `cypher_lits[i]` elsewhere. `None` when
/// the counts differ or the text isn't a graph write.
#[must_use]
pub fn bind_params(sql: &str, sql_lits: &[String], cypher_lits: &[String]) -> Option<String> {
    let spans = crate::graph_table::param_spans(sql);
    if spans.len() != sql_lits.len() || spans.len() != cypher_lits.len() {
        return None;
    }
    let dml = parse(sql)?.ok()?;
    // A `GRAPH_TABLE` inside an SQL source takes Cypher literals again.
    let calls: Vec<(usize, usize)> = crate::graph_table::find(sql)
        .map(|v| v.iter().map(|c| c.span).collect())
        .unwrap_or_default();
    let inside: Vec<(usize, usize)> = dml
        .sources
        .iter()
        .filter_map(|s| match s {
            Source::Sql { span, .. } => Some(*span),
            Source::Match { .. } => None,
        })
        .collect();
    let mut out = String::with_capacity(sql.len() + 16 * spans.len());
    let mut last = 0;
    for (k, (a, b)) in spans.iter().enumerate() {
        out.push_str(&sql[last..*a]);
        let in_sql = inside.iter().any(|(s, e)| *s <= *a && *a < *e)
            && !calls.iter().any(|(s, e)| *s <= *a && *a < *e);
        out.push_str(if in_sql {
            &sql_lits[k]
        } else {
            &cypher_lits[k]
        });
        last = *b;
    }
    out.push_str(&sql[last..]);
    Some(out)
}

/// MySQL column types, as an SQL source's rows carry them.
mod my {
    pub(super) const DECIMAL: u8 = 0;
    pub(super) const TINY: u8 = 1;
    pub(super) const SHORT: u8 = 2;
    pub(super) const LONG: u8 = 3;
    pub(super) const FLOAT: u8 = 4;
    pub(super) const DOUBLE: u8 = 5;
    pub(super) const TIMESTAMP: u8 = 7;
    pub(super) const LONGLONG: u8 = 8;
    pub(super) const INT24: u8 = 9;
    pub(super) const DATE: u8 = 10;
    pub(super) const TIME: u8 = 11;
    pub(super) const DATETIME: u8 = 12;
    pub(super) const YEAR: u8 = 13;
    pub(super) const NEWDATE: u8 = 14;
    pub(super) const BIT: u8 = 16;
    pub(super) const TIMESTAMP2: u8 = 17;
    pub(super) const DATETIME2: u8 = 18;
    pub(super) const TIME2: u8 = 19;
    pub(super) const JSON: u8 = 245;
    pub(super) const NEWDECIMAL: u8 = 246;
}

/// A value of an SQL source's row as a graph value (SE1932): integers as
/// integers, a `DECIMAL` without a fraction as an integer and with one as a
/// float, floats as floats, `DATE` as a date, `DATETIME` and `TIMESTAMP` as
/// local datetimes, a `TIME` within a day as a local time, `JSON` as its
/// value (objects as maps, arrays as lists), `BIT` as an integer, binary
/// strings as byte arrays, other text as strings. `text` is the value as
/// the text protocol carries it (`None`: NULL).
#[must_use]
pub fn sql_value(ty: u8, binary: bool, text: Option<&[u8]>) -> Value {
    let Some(b) = text else {
        return Value::Null;
    };
    let s = || String::from_utf8_lossy(b).into_owned();
    let st = std::str::from_utf8(b).ok().map(str::trim);
    match ty {
        my::TINY | my::SHORT | my::LONG | my::LONGLONG | my::INT24 | my::YEAR => {
            match st.and_then(|t| t.parse::<i64>().ok()) {
                Some(i) => Value::Int(i),
                None => st
                    .and_then(|t| t.parse::<f64>().ok())
                    .map_or_else(|| Value::String(s()), Value::Float),
            }
        }
        my::DECIMAL | my::NEWDECIMAL => {
            let Some(t) = st else {
                return Value::String(s());
            };
            if !t.contains(['.', 'e', 'E'])
                && let Ok(i) = t.parse::<i64>()
            {
                return Value::Int(i);
            }
            t.parse::<f64>()
                .map_or_else(|_| Value::String(s()), Value::Float)
        }
        my::FLOAT | my::DOUBLE => st
            .and_then(|t| t.parse::<f64>().ok())
            .map_or_else(|| Value::String(s()), Value::Float),
        my::DATE | my::NEWDATE => st
            .and_then(|t| chrono::NaiveDate::parse_from_str(t, "%Y-%m-%d").ok())
            .map_or_else(|| Value::String(s()), Value::Date),
        my::DATETIME | my::DATETIME2 | my::TIMESTAMP | my::TIMESTAMP2 => st
            .and_then(|t| chrono::NaiveDateTime::parse_from_str(t, "%Y-%m-%d %H:%M:%S%.f").ok())
            .map_or_else(|| Value::String(s()), Value::LocalDateTime),
        my::TIME | my::TIME2 => st
            .and_then(|t| chrono::NaiveTime::parse_from_str(t, "%H:%M:%S%.f").ok())
            .map_or_else(|| Value::String(s()), Value::LocalTime),
        my::JSON => serde_json::from_slice::<serde_json::Value>(b)
            .map_or_else(|_| Value::String(s()), |j| crate::value::from_json(&j)),
        my::BIT => {
            let mut n: i64 = 0;
            for x in b.iter().take(8) {
                n = (n << 8) | i64::from(*x);
            }
            Value::Int(n)
        }
        _ if binary => Value::Bytes(b.to_vec()),
        _ => Value::String(s()),
    }
}

/// Neo4j's update counters in the order an answer lists them, with their
/// words.
const COUNTERS: &[(&str, &str)] = &[
    ("nodes-created", "Nodes created"),
    ("nodes-deleted", "Nodes deleted"),
    ("relationships-created", "Relationships created"),
    ("relationships-deleted", "Relationships deleted"),
    ("properties-set", "Properties set"),
    ("labels-added", "Labels added"),
    ("labels-removed", "Labels removed"),
];

/// A write's answer from its counters: the affected count (their sum) and
/// the OK packet's text (`Nodes created: 2, Properties set: 4`; empty when
/// nothing changed).
#[must_use]
pub fn summary(stats: &BTreeMap<String, i64>) -> (u64, String) {
    let mut n = 0u64;
    let mut parts = Vec::new();
    for (k, words) in COUNTERS {
        if let Some(v) = stats.get(*k).copied().filter(|v| *v > 0) {
            n = n.saturating_add(u64::try_from(v).unwrap_or(0));
            parts.push(format!("{words}: {v}"));
        }
    }
    (n, parts.join(", "))
}

#[cfg(test)]
mod tests;
