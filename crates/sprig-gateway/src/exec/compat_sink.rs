//! MySQL's key names in 1062 on the MySQL persona.
//!
//! MariaDB names the key alone (`'PRIMARY'`); MySQL 8.4 names it with its
//! table (`'p.PRIMARY'`). Neither MariaDB's message nor the router's own
//! 1062 (from its lookup tables) says the table, so the statement
//! does: [`sprig_sql::compat::errmap::dup_key_table`] reads the target of
//! a single-table `INSERT`, `REPLACE`, `UPDATE` or `LOAD DATA`, and this
//! sink adds it to any 1062 the statement's response carries. Everything
//! else passes through, except an error naming a functional key part's
//! hidden column (`_sprig_fx_..`, a value that doesn't fit it) or one a
//! hidden column's expression may have raised (a failed cast or date
//! conversion): the sink holds it back ([`DupKeySink::take_held`]) for the
//! caller to answer MySQL's 3752 or 3751 naming the index, or to send it
//! as it was (`exec::mysql_ddl`).

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::ColumnDef;
use sprig_proto_mysql::packets::OkPacket;

use crate::pipeline::{EndOfRows, ResultSink, RowFormat, RowValues, Wire};

/// A sink that names the table in 1062 messages.
pub(super) struct DupKeySink<'a> {
    pub(super) inner: &'a mut dyn ResultSink,
    pub(super) table: &'a str,
    /// An error naming a hidden column, held back (module docs).
    pub(super) held: Option<SprigError>,
}

impl<'a> DupKeySink<'a> {
    /// Over `inner`, for a statement whose target is `table`.
    pub(super) fn new(inner: &'a mut dyn ResultSink, table: &'a str) -> Self {
        Self {
            inner,
            table,
            held: None,
        }
    }

    /// The error held back, if any; the caller sends it (mapped).
    pub(super) fn take_held(&mut self) -> Option<SprigError> {
        self.held.take()
    }
}

/// `e` with the table in a 1062's key name, if it is one.
pub(super) fn map(e: SprigError, table: Option<&str>) -> SprigError {
    match table.and_then(|t| sprig_sql::compat::errmap::with_dup_key_table(&e, t)) {
        Some(m) => m,
        None => e,
    }
}

#[async_trait]
impl ResultSink for DupKeySink<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.inner.begin_rows(columns, format).await
    }

    async fn begin_rows_raw(&mut self, defs: &[Bytes], format: RowFormat) -> Result<()> {
        self.inner.begin_rows_raw(defs, format).await
    }

    async fn cursor_opened(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.inner.cursor_opened(columns, end).await
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        self.inner.row(values).await
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        self.inner.raw_row(payload).await
    }

    fn try_raw_row(&mut self, payload: Bytes) -> std::result::Result<Result<()>, Bytes> {
        self.inner.try_raw_row(payload)
    }

    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.inner.end_rows(end).await
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.inner.ok(ok).await
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        let code = err.protocol().mysql_errno;
        if self.held.is_none()
            && (sprig_sql::compat::mysqlddl::fx_value_error(code, &err.message).is_some()
                || sprig_sql::compat::mysqlddl::fx_eval_error(code, &err.message).is_some())
        {
            self.held = Some(SprigError {
                kind: err.kind,
                message: err.message.clone(),
                retryable: err.retryable,
                source: None,
            });
            return Ok(());
        }
        match sprig_sql::compat::errmap::with_dup_key_table(err, self.table) {
            Some(m) => self.inner.error(&m).await,
            None => self.inner.error(err).await,
        }
    }

    async fn column_list(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.inner.column_list(columns, end).await
    }

    async fn local_infile_request(&mut self, file_name: &[u8]) -> Result<()> {
        self.inner.local_infile_request(file_name).await
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        self.inner.local_infile_read().await
    }

    async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }

    fn finished(&self) -> bool {
        self.held.is_some() || self.inner.finished()
    }
}

/// Resultsets as MySQL 8.4 sends them on the MySQL persona:
///
/// - computed integers are `LONGLONG` and `YEAR(..)` is `YEAR`, where
///   MariaDB sends `LONG` ([`sprig_sql::compat::intmeta`]):
///   the statement is parsed only when a resultset has an expression
///   column of a small integer type, and binary rows are re-encoded for
///   the changed columns;
/// - JSON values (type 245) are printed MySQL's way
///   ([`sprig_sql::compat::jsontext`]), in text and binary rows.
///
/// A cursor's columns are left as MariaDB's, since its rows come with
/// later fetches.
pub(super) struct IntMetaSink<'a> {
    inner: &'a mut dyn ResultSink,
    sql: &'a [u8],
    lex: sprig_sql::lex::LexOptions,
    /// The statement's plan, once read.
    plan: PlanState,
    /// The current resultset, when its rows change.
    cur: Option<Rows>,
    /// The session's `@sprig_explain_remote`: tree forms carry SprigDB's
    /// remote-read note.
    remote_note: bool,
}

/// Whether the statement's plan has been read.
enum PlanState {
    Unread,
    Read(Option<sprig_sql::compat::intmeta::Plan>),
}

/// A resultset whose rows the sink rewrites.
struct Rows {
    format: RowFormat,
    /// The backend's columns (how rows arrive) and the client's.
    before: Vec<ColumnDef>,
    after: Vec<ColumnDef>,
    widened: bool,
    /// JSON columns.
    json: Vec<usize>,
    /// Functional key parts' expressions of `SHOW INDEX` and
    /// `STATISTICS.EXPRESSION`: printed MySQL's way.
    exprs: Vec<usize>,
    /// Stored programs' text as written: every
    /// value with a marked segment (`sprig_sql::compat::stored::
    /// restore_original`), for statements that can read stored code.
    originals: bool,
    /// Columns of `exprs` holding a check's clause.
    checks: Vec<usize>,
    /// `SHOW` columns holding collation names (`Collation`,
    /// `collation_connection`, `Database Collation`, `SHOW CHARACTER
    /// SET`'s `Default collation`) and `SHOW CREATE
    /// DATABASE`'s text: MySQL's names.
    colls: Vec<usize>,
    /// `SHOW CREATE TRIGGER`'s statement: the head as
    /// MySQL rebuilds it ([`sprig_sql::compat::trigger`]).
    trigs: Vec<usize>,
    /// `SHOW PROCEDURE STATUS` and `SHOW FUNCTION STATUS`: MySQL's
    /// `Language` column (always `SQL`) goes in at this
    /// position of the client's columns (text rows; `after` stays the
    /// backend's shape).
    language: Option<usize>,
    /// A traditional `EXPLAIN`: `partitions` goes in at
    /// [`sprig_sql::compat::explain::PARTITIONS_AT`] (text rows).
    explain: bool,
    /// `EXPLAIN FORMAT=TREE` or `EXPLAIN ANALYZE`: MariaDB's
    /// JSON plan rendered as MySQL's tree; `(analyze, outer LIMIT,
    /// SprigDB's remote-read note)`.
    tree: Option<(bool, Option<u64>, bool)>,
}

impl<'a> IntMetaSink<'a> {
    pub(super) fn new(
        inner: &'a mut dyn ResultSink,
        sql: &'a [u8],
        lex: sprig_sql::lex::LexOptions,
    ) -> Self {
        Self {
            inner,
            sql,
            lex,
            plan: PlanState::Unread,
            cur: None,
            remote_note: false,
        }
    }

    /// With the session's `@sprig_explain_remote` (`on`): `EXPLAIN
    /// FORMAT=TREE` and `EXPLAIN ANALYZE` note the shards read on other
    /// nodes under their tables' iterators.
    pub(super) fn explain_remote(mut self, on: bool) -> Self {
        self.remote_note = on;
        self
    }

    /// Whether a statement can have a resultset worth checking: a query,
    /// `EXECUTE`, `CALL` or `TABLE`.
    pub(super) fn wanted(sql: &[u8]) -> bool {
        let t = sql.trim_ascii_start();
        let t = t.strip_prefix(b"(").unwrap_or(t).trim_ascii_start();
        let starts = |w: &[u8]| t.len() >= w.len() && t[..w.len()].eq_ignore_ascii_case(w);
        // `EXECUTE`, `CALL` and `TABLE`: no plan, but JSON values.
        starts(b"WITH")
            || starts(b"EXPLAIN")
            || starts(b"SELECT")
            || starts(b"EXECUTE")
            || starts(b"CALL")
            || starts(b"TABLE")
            || starts(b"SHOW")
    }

    /// `columns` as MySQL types them, if any changes.
    fn fixed(&mut self, columns: &[ColumnDef]) -> Option<Vec<ColumnDef>> {
        use sprig_sql::compat::intmeta;
        // `SHOW` is wanted only for `SHOW INDEX`'s expressions.
        if !intmeta::candidates(columns)
            || self
                .sql
                .trim_ascii_start()
                .get(..4)
                .is_some_and(|w| w.eq_ignore_ascii_case(b"SHOW"))
        {
            return None;
        }
        if matches!(self.plan, PlanState::Unread) {
            self.plan = PlanState::Read(intmeta::plan(self.sql, &self.lex));
        }
        let PlanState::Read(Some(plan)) = &self.plan else {
            return None;
        };
        let mut cols = columns.to_vec();
        intmeta::apply(plan, &mut cols).then_some(cols)
    }

    /// Starts a resultset: the client's columns, and the row state.
    #[allow(clippy::too_many_lines)] // one branch per kind of rewrite
    fn start(&mut self, columns: &[ColumnDef], format: RowFormat) -> Option<Vec<ColumnDef>> {
        self.cur = None;
        // MySQL's twelve EXPLAIN columns.
        // Binary rows too (a prepared EXPLAIN).
        // With a last `partitions` column: a split table's shards (SE2465).
        let names = || columns.iter().map(|c| &c.name[..]);
        if sprig_sql::compat::explain::is_explain_extended(names())
            || sprig_sql::compat::explain::is_explain_extended_with_partitions(names())
        {
            let after = explain_columns(&columns[..EXTENDED_COLUMNS]);
            self.cur = Some(Rows {
                format,
                before: columns.to_vec(),
                after: after.clone(),
                widened: false,
                json: Vec::new(),
                exprs: Vec::new(),
                originals: false,
                checks: Vec::new(),
                colls: Vec::new(),
                trigs: Vec::new(),
                language: None,
                explain: true,
                tree: None,
            });
            return Some(after);
        }
        // MySQL's tree formats from MariaDB's JSON.
        if format == RowFormat::Text
            && columns.len() == 1
            && (&columns[0].name[..] == b"EXPLAIN" || &columns[0].name[..] == b"ANALYZE")
            && let Some(analyze) = sprig_sql::compat::explain::tree_request(self.sql, &self.lex)
        {
            let limit = sprig_sql::compat::explain::outer_limit(self.sql, &self.lex);
            let mut after = columns.to_vec();
            after[0].name = Bytes::from_static(b"EXPLAIN");
            self.cur = Some(Rows {
                format,
                before: columns.to_vec(),
                after: after.clone(),
                widened: false,
                json: Vec::new(),
                exprs: Vec::new(),
                originals: false,
                checks: Vec::new(),
                colls: Vec::new(),
                trigs: Vec::new(),
                language: None,
                explain: false,
                tree: Some((analyze, limit, self.remote_note)),
            });
            return Some(after);
        }
        let fixed = self.fixed(columns);
        let after = fixed.as_deref().unwrap_or(columns);
        let json: Vec<usize> = after
            .iter()
            .enumerate()
            .filter(|(_, c)| c.col_type == sprig_proto_mysql::resultset::column_type::JSON)
            .map(|(i, _)| i)
            .collect();
        let show = self
            .sql
            .trim_ascii_start()
            .get(..4)
            .is_some_and(|w| w.eq_ignore_ascii_case(b"SHOW"));
        let has = |w: &[u8]| self.sql.windows(w.len()).any(|x| x.eq_ignore_ascii_case(w));
        // A check's clause, as MySQL prints it. Clients alias
        // it (Rails: `cc.check_clause AS expression`, whose metadata names
        // no table), so in a statement over `CHECK_CONSTRAINTS` its one
        // long text column is taken for the clause.
        let over_checks = has(b"CHECK_CONSTRAINTS");
        let checks: Vec<usize> = after
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                (c.name.eq_ignore_ascii_case(b"CHECK_CLAUSE")
                    && c.table.eq_ignore_ascii_case(b"CHECK_CONSTRAINTS"))
                    || (over_checks
                        && c.charset != 63
                        && matches!(
                            c.col_type,
                            sprig_proto_mysql::resultset::column_type::BLOB
                                | sprig_proto_mysql::resultset::column_type::MEDIUM_BLOB
                                | sprig_proto_mysql::resultset::column_type::LONG_BLOB
                        ))
            })
            .map(|(i, _)| i)
            .collect();
        let exprs: Vec<usize> = after
            .iter()
            .enumerate()
            .filter(|(i, c)| {
                (c.name.eq_ignore_ascii_case(b"expression")
                    && (show || c.table.eq_ignore_ascii_case(b"STATISTICS")))
                    || checks.contains(i)
            })
            .map(|(i, _)| i)
            .collect();
        let originals = (show && has(b"CREATE"))
            || has(b"ROUTINE")
            || has(b"TRIGGER")
            || has(b"EVENT")
            || has(b"PROC");
        let colls: Vec<usize> = if show {
            after
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    [
                        &b"Collation"[..],
                        b"collation_connection",
                        b"Database Collation",
                        b"Default collation",
                        b"Create Database",
                    ]
                    .iter()
                    .any(|n| c.name.eq_ignore_ascii_case(n))
                })
                .map(|(i, _)| i)
                .collect()
        } else {
            Vec::new()
        };
        let trigs: Vec<usize> = if show {
            after
                .iter()
                .enumerate()
                .filter(|(_, c)| c.name.eq_ignore_ascii_case(b"SQL Original Statement"))
                .map(|(i, _)| i)
                .collect()
        } else {
            Vec::new()
        };
        let language = if show && format == RowFormat::Text {
            routine_status_language_at(after)
        } else {
            None
        };
        let widened = fixed.is_some() && format == RowFormat::Binary;
        if widened
            || !json.is_empty()
            || !exprs.is_empty()
            || originals
            || !colls.is_empty()
            || !trigs.is_empty()
            || language.is_some()
        {
            self.cur = Some(Rows {
                format,
                before: columns.to_vec(),
                after: after.to_vec(),
                widened,
                json,
                exprs,
                originals,
                checks,
                colls,
                trigs,
                language,
                explain: false,
                tree: None,
            });
        }
        if let Some(at) = language {
            let mut with_language = after.to_vec();
            with_language.insert(at, language_column(&after[at - 1]));
            return Some(with_language);
        }
        fixed
    }
}

/// Where MySQL's `Language` column goes in a `SHOW PROCEDURE STATUS` or
/// `SHOW FUNCTION STATUS` result (after `Type`), when MariaDB's lacks it.
fn routine_status_language_at(columns: &[ColumnDef]) -> Option<usize> {
    let at = |n: &[u8]| columns.iter().position(|c| c.name.eq_ignore_ascii_case(n));
    let ty = at(b"Type")?;
    (at(b"Db") == Some(0)
        && at(b"Name") == Some(1)
        && at(b"Definer") == Some(ty + 1)
        && at(b"Language").is_none())
    .then_some(ty + 1)
}

/// MySQL's `Language` column, shaped like `Type` (a short text column).
fn language_column(like: &ColumnDef) -> ColumnDef {
    let mut c = like.clone();
    c.name = Bytes::from_static(b"Language");
    c.org_name = Bytes::from_static(b"Language");
    c
}

/// How many columns MariaDB's `EXPLAIN EXTENDED` has.
const EXTENDED_COLUMNS: usize = sprig_sql::compat::explain::EXPLAIN_EXTENDED_COLUMNS.len();

/// A traditional `EXPLAIN`'s text row as MySQL 8.4 sends it: `partitions`
/// after `table`, from the engine's last column when it sent one (a split
/// table's shards, SE2465), else `NULL`.
fn explain_text(mut vals: Vec<Option<&[u8]>>) -> Vec<Option<&[u8]>> {
    let parts = if vals.len() > EXTENDED_COLUMNS {
        vals.pop().flatten()
    } else {
        None
    };
    vals.insert(sprig_sql::compat::explain::PARTITIONS_AT, parts);
    vals
}

/// MariaDB's `EXPLAIN EXTENDED` columns as MySQL 8.4's `EXPLAIN` has
/// them: `partitions` (`MEDIUM_BLOB`) after `table`, `rows` a `LONGLONG`.
fn explain_columns(columns: &[ColumnDef]) -> Vec<ColumnDef> {
    use sprig_proto_mysql::resultset::column_type;
    let mut after = columns.to_vec();
    if let Some(rows) = after.get_mut(8) {
        rows.col_type = column_type::LONGLONG;
        rows.charset = 63;
        rows.length = 11;
        rows.decimals = 0;
        // UNSIGNED and BINARY, as MySQL sends them.
        rows.flags = (1 << 5) | (1 << 7);
    }
    let mut partitions = columns[2].clone();
    partitions.name = Bytes::from_static(b"partitions");
    partitions.org_name = Bytes::new();
    partitions.col_type = column_type::MEDIUM_BLOB;
    partitions.length = 25_264_128;
    partitions.flags = 0;
    after.insert(sprig_sql::compat::explain::PARTITIONS_AT, partitions);
    after
}

/// A prepared EXPLAIN's binary row as MySQL 8.4 sends it: `partitions`
/// after `table` (from the engine's last column when it sent one, else
/// `NULL`), and `rows` an integer (MariaDB sends it as text).
fn explain_binary(mut vals: Vec<sprig_proto_mysql::Value>) -> Vec<sprig_proto_mysql::Value> {
    use sprig_proto_mysql::Value;
    let parts = if vals.len() > EXTENDED_COLUMNS {
        vals.pop().unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    if let Some(v) = vals.get_mut(8)
        && let Value::Bytes(b) = v
        && let Some(n) = std::str::from_utf8(b)
            .ok()
            .and_then(|t| t.parse::<i64>().ok())
    {
        *v = Value::Int(n);
    }
    vals.insert(sprig_sql::compat::explain::PARTITIONS_AT, parts);
    vals
}

/// One JSON value printed MySQL's way, if that changes it.
fn json_value(v: &[u8]) -> Option<Vec<u8>> {
    use sprig_sql::compat::jsontext;
    if !jsontext::may_change(v) {
        return None;
    }
    jsontext::canonical(v).filter(|c| c.as_slice() != v)
}

/// A functional key part's expression (MariaDB's text) as MySQL prints
/// it in `SHOW INDEX` and `STATISTICS`, if that changes it: its item text
/// with each `'` written `\'` (MySQL 8.4.11 does), MariaDB's text when the
/// printer doesn't know a construct.
fn expr_value(v: &[u8]) -> Option<Vec<u8>> {
    let t = std::str::from_utf8(v).ok()?;
    let p = sprig_sql::compat::exprprint::mysql_expr(t, "utf8mb4").unwrap_or_else(|| t.to_owned());
    let p = p.replace('\'', "\\'").into_bytes();
    (p.as_slice() != v).then_some(p)
}

/// A check's clause (`CHECK_CONSTRAINTS.CHECK_CLAUSE`; 3306's view puts it
/// in parentheses) as MySQL 8.4 prints it, if that changes it: the
/// expression printed MySQL's way, each `'` written `\'` (Rails
/// compares it, `_utf8mb4'x'` included). MariaDB's text when the
/// printer doesn't know a construct.
fn check_value(v: &[u8]) -> Option<Vec<u8>> {
    let t = std::str::from_utf8(v).ok()?;
    let inner = t
        .strip_prefix('(')
        .and_then(|x| x.strip_suffix(')'))
        .filter(|x| sprig_sql::compat::exprprint::mysql_expr(x, "utf8mb4").is_some())
        .unwrap_or(t);
    let p =
        sprig_sql::compat::exprprint::mysql_expr(inner, "utf8mb4").unwrap_or_else(|| t.to_owned());
    let p = p.replace('\'', "\\'").into_bytes();
    (p.as_slice() != v).then_some(p)
}

/// A `SHOW` value holding a collation name (or `SHOW CREATE DATABASE`'s
/// text, `column` names which) with MySQL's names, if that changes it.
fn coll_value(column: &[u8], v: &[u8]) -> Option<Vec<u8>> {
    use sprig_sql::compat::schema;
    let t = std::str::from_utf8(v).ok()?;
    let m = if column.eq_ignore_ascii_case(b"Create Database") {
        schema::mysql_create_database(t)
    } else {
        schema::mysql_collation_value(t).to_owned()
    };
    (m.as_bytes() != v).then(|| m.into_bytes())
}

impl Rows {
    /// The columns whose values may change.
    fn checked(&self) -> Vec<usize> {
        if self.originals {
            (0..self.after.len()).collect()
        } else {
            self.json
                .iter()
                .chain(&self.exprs)
                .chain(&self.colls)
                .chain(&self.trigs)
                .copied()
                .collect()
        }
    }

    /// Column `i`'s value `v` as the client gets it, if it changes.
    fn fix(&self, i: usize, v: &[u8]) -> Option<Vec<u8>> {
        if self.trigs.contains(&i) {
            let restored = (self.originals && sprig_sql::compat::stored::has_original(v))
                .then(|| sprig_sql::compat::stored::restore_original(v))
                .flatten();
            let t = std::str::from_utf8(restored.as_deref().unwrap_or(v)).ok()?;
            return sprig_sql::compat::trigger::mysql_trigger_statement(t)
                .map(String::into_bytes)
                .or(restored);
        }
        if self.originals && sprig_sql::compat::stored::has_original(v) {
            return sprig_sql::compat::stored::restore_original(v);
        }
        if self.colls.contains(&i) {
            return coll_value(&self.after[i].name, v);
        }
        if self.checks.contains(&i) {
            check_value(v)
        } else if self.exprs.contains(&i) {
            expr_value(v)
        } else {
            json_value(v)
        }
    }

    /// A row as the client gets it; `None` when it is unchanged.
    fn rewrite(&self, payload: &Bytes) -> Option<Bytes> {
        use sprig_proto_mysql::Value;
        use sprig_proto_mysql::resultset::{
            decode_binary_row, decode_text_row, encode_binary_row, encode_text_row,
        };
        if let (RowFormat::Text, Some((analyze, limit, note))) = (self.format, self.tree) {
            let vals = decode_text_row(payload, 1).ok()?;
            let plan = vals.first().copied().flatten()?;
            let t = sprig_sql::compat::explain::tree_noted(plan, analyze, limit, note)?;
            return Some(encode_text_row([Some(t.as_bytes())]));
        }
        match self.format {
            RowFormat::Text if self.explain => {
                let vals = decode_text_row(payload, self.before.len()).ok()?;
                Some(encode_text_row(explain_text(vals)))
            }
            RowFormat::Text => {
                if self.json.is_empty()
                    && self.exprs.is_empty()
                    && self.colls.is_empty()
                    && self.trigs.is_empty()
                    && self.language.is_none()
                    && !self.originals
                {
                    return None;
                }
                let vals = decode_text_row(payload, self.after.len()).ok()?;
                let mut fixed: Vec<Option<Vec<u8>>> = vec![None; vals.len()];
                let mut any = false;
                for i in self.checked() {
                    if let Some(Some(v)) = vals.get(i)
                        && let Some(c) = self.fix(i, v)
                    {
                        fixed[i] = Some(c);
                        any = true;
                    }
                }
                if !any && self.language.is_none() {
                    return None;
                }
                let mut out: Vec<Option<&[u8]>> = vals
                    .iter()
                    .zip(&fixed)
                    .map(|(v, f)| f.as_deref().or(*v))
                    .collect();
                if let Some(at) = self.language {
                    out.insert(at.min(out.len()), Some(b"SQL"));
                }
                Some(encode_text_row(out))
            }
            RowFormat::Binary if self.explain => {
                let vals = decode_binary_row(payload, &self.before).ok()?;
                encode_binary_row(&explain_binary(vals), &self.after).ok()
            }
            RowFormat::Binary => {
                let mut vals = decode_binary_row(payload, &self.before).ok()?;
                let mut any = self.widened;
                for i in self.checked() {
                    if let Some(Value::Bytes(b)) = vals.get(i)
                        && let Some(c) = self.fix(i, b)
                    {
                        vals[i] = Value::Bytes(Bytes::from(c));
                        any = true;
                    }
                }
                if !any {
                    return None;
                }
                encode_binary_row(&vals, &self.after).ok()
            }
        }
    }
}

#[async_trait]
impl ResultSink for IntMetaSink<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }

    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        match self.start(columns, format) {
            Some(cols) => self.inner.begin_rows(&cols, format).await,
            None => self.inner.begin_rows(columns, format).await,
        }
    }

    async fn begin_rows_raw(&mut self, defs: &[Bytes], format: RowFormat) -> Result<()> {
        self.cur = None;
        let caps = self.inner.wire().caps;
        let decoded: Option<Vec<ColumnDef>> = defs
            .iter()
            .map(|d| ColumnDef::decode(d, caps).ok())
            .collect();
        let Some(cols) = decoded else {
            return self.inner.begin_rows_raw(defs, format).await;
        };
        match self.start(&cols, format) {
            Some(after) => self.inner.begin_rows(&after, format).await,
            None => self.inner.begin_rows_raw(defs, format).await,
        }
    }

    async fn cursor_opened(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.cur = None;
        self.inner.cursor_opened(columns, end).await
    }

    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        if let (Some(cur), RowValues::Text(vals)) = (&self.cur, &values)
            && cur.explain
        {
            let out = explain_text(vals.to_vec());
            return self.inner.row(RowValues::Text(&out)).await;
        }
        // A prepared EXPLAIN's decoded binary rows.
        if let (Some(cur), RowValues::Binary(vals)) = (&self.cur, &values)
            && cur.explain
        {
            let out = explain_binary(vals.to_vec());
            return self.inner.row(RowValues::Binary(&out)).await;
        }
        if let (Some(cur), RowValues::Text(vals)) = (&self.cur, &values)
            && let Some((analyze, limit, note)) = cur.tree
            && let Some(Some(plan)) = vals.first()
            && let Some(t) = sprig_sql::compat::explain::tree_noted(plan, analyze, limit, note)
        {
            return self.inner.row(RowValues::Text(&[Some(t.as_bytes())])).await;
        }
        // Rows the gateway built (sharded tenants): JSON text values.
        if let (Some(cur), RowValues::Text(vals)) = (&self.cur, &values)
            && !(cur.json.is_empty()
                && cur.exprs.is_empty()
                && cur.colls.is_empty()
                && cur.trigs.is_empty()
                && cur.language.is_none()
                && !cur.originals)
        {
            let mut fixed: Vec<Option<Vec<u8>>> = vec![None; vals.len()];
            for i in cur.checked() {
                if let Some(Some(v)) = vals.get(i) {
                    fixed[i] = cur.fix(i, v);
                }
            }
            if fixed.iter().any(Option::is_some) || cur.language.is_some() {
                let mut out: Vec<Option<&[u8]>> = vals
                    .iter()
                    .zip(&fixed)
                    .map(|(v, f)| f.as_deref().or(*v))
                    .collect();
                if let Some(at) = cur.language {
                    out.insert(at.min(out.len()), Some(b"SQL"));
                }
                return self.inner.row(RowValues::Text(&out)).await;
            }
        }
        self.inner.row(values).await
    }

    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        match self.cur.as_ref().and_then(|c| c.rewrite(&payload)) {
            Some(row) => self.inner.raw_row(row).await,
            None => self.inner.raw_row(payload).await,
        }
    }

    fn try_raw_row(&mut self, payload: Bytes) -> std::result::Result<Result<()>, Bytes> {
        match self.cur.as_ref().and_then(|c| c.rewrite(&payload)) {
            // Handed back as it came: `raw_row` rewrites it again.
            Some(row) => self.inner.try_raw_row(row).map_err(|_| payload),
            None => self.inner.try_raw_row(payload),
        }
    }

    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.cur = None;
        self.inner.end_rows(end).await
    }

    async fn ok(&mut self, ok: OkPacket) -> Result<()> {
        self.inner.ok(ok).await
    }

    async fn error(&mut self, err: &SprigError) -> Result<()> {
        self.inner.error(err).await
    }

    async fn column_list(&mut self, columns: &[ColumnDef], end: EndOfRows) -> Result<()> {
        self.inner.column_list(columns, end).await
    }

    async fn local_infile_request(&mut self, file_name: &[u8]) -> Result<()> {
        self.inner.local_infile_request(file_name).await
    }

    async fn local_infile_read(&mut self) -> Result<Bytes> {
        self.inner.local_infile_read().await
    }

    async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }

    fn finished(&self) -> bool {
        self.inner.finished()
    }
}

#[cfg(test)]
mod tests {
    use super::{check_value, coll_value, explain_binary, explain_text, expr_value};

    /// Keeps the rows a sink was given, as text.
    #[derive(Default)]
    struct Keep {
        rows: Vec<Vec<Option<Vec<u8>>>>,
    }

    #[async_trait::async_trait]
    impl crate::pipeline::ResultSink for Keep {
        fn wire(&self) -> crate::pipeline::Wire {
            crate::pipeline::Wire {
                persona: sprig_proto_mysql::Persona::MySql84,
                caps: sprig_proto_mysql::Caps::empty(),
            }
        }
        async fn begin_rows(
            &mut self,
            _columns: &[sprig_proto_mysql::ColumnDef],
            _format: crate::pipeline::RowFormat,
        ) -> sprig_common::Result<()> {
            Ok(())
        }
        async fn row(
            &mut self,
            values: crate::pipeline::RowValues<'_>,
        ) -> sprig_common::Result<()> {
            if let crate::pipeline::RowValues::Text(v) = values {
                self.rows
                    .push(v.iter().map(|c| c.map(<[u8]>::to_vec)).collect());
            }
            Ok(())
        }
        async fn raw_row(&mut self, payload: bytes::Bytes) -> sprig_common::Result<()> {
            let v = sprig_proto_mysql::resultset::decode_text_row(&payload, 1).unwrap();
            self.rows
                .push(v.iter().map(|c| c.map(<[u8]>::to_vec)).collect());
            Ok(())
        }
        async fn end_rows(&mut self, _end: crate::pipeline::EndOfRows) -> sprig_common::Result<()> {
            Ok(())
        }
        async fn ok(
            &mut self,
            _ok: sprig_proto_mysql::packets::OkPacket,
        ) -> sprig_common::Result<()> {
            Ok(())
        }
        async fn error(&mut self, _err: &sprig_common::SprigError) -> sprig_common::Result<()> {
            Ok(())
        }
        async fn column_list(
            &mut self,
            _columns: &[sprig_proto_mysql::ColumnDef],
            _end: crate::pipeline::EndOfRows,
        ) -> sprig_common::Result<()> {
            Ok(())
        }
        async fn local_infile_request(&mut self, _file_name: &[u8]) -> sprig_common::Result<()> {
            Ok(())
        }
        async fn local_infile_read(&mut self) -> sprig_common::Result<bytes::Bytes> {
            Ok(bytes::Bytes::new())
        }
        async fn flush(&mut self) -> sprig_common::Result<()> {
            Ok(())
        }
        fn finished(&self) -> bool {
            false
        }
    }

    /// The tree the 3306 sink sends for `sql` when the engine answers
    /// with `plan` (once as a raw text row, once decoded).
    async fn drawn(sql: &str, plan: &[u8], note: bool) -> Vec<String> {
        use crate::pipeline::{ResultSink, RowFormat, RowValues};
        let mut keep = Keep::default();
        {
            let mut sink = super::IntMetaSink::new(
                &mut keep,
                sql.as_bytes(),
                sprig_sql::lex::LexOptions::mysql84(),
            )
            .explain_remote(note);
            let col = sprig_proto_mysql::ColumnDef {
                name: bytes::Bytes::from_static(b"ANALYZE"),
                ..Default::default()
            };
            for raw in [true, false] {
                sink.begin_rows(std::slice::from_ref(&col), RowFormat::Text)
                    .await
                    .unwrap();
                if raw {
                    let row = sprig_proto_mysql::resultset::encode_text_row([Some(plan)]);
                    sink.raw_row(row).await.unwrap();
                } else {
                    sink.row(RowValues::Text(&[Some(plan)])).await.unwrap();
                }
            }
        }
        keep.rows
            .into_iter()
            .map(|r| String::from_utf8(r[0].clone().unwrap()).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn tree_forms_note_remote_reads_only_when_the_session_asks() {
        // SE2513 (c): the plan's JSON as the engine answers a split table
        // read in part on node 2 (SE2465's `remote`).
        let plan = br#"{"query_block":{"select_id":1,"r_loops":1,"nested_loop":[{"table":{"table_name":"big","partitions":["shard2","shard3","shard4","shard5"],"access_type":"ALL","loops":1,"r_loops":1,"rows":2000,"r_rows":2000,"cost":0.3,"r_table_time_ms":1.5,"filtered":100,"r_filtered":1,"attached_condition":"big.k = 7","remote":{"reads":[{"node":2,"partitions":["shard3","shard5"]}],"pushed_down":["condition"]}}}]}}"#;
        let note = "-> Remote read on node 2: shard3, shard5 (pushed: condition)";
        for (sql, analyze) in [
            ("EXPLAIN FORMAT=TREE SELECT id FROM big WHERE k = 7", false),
            ("EXPLAIN ANALYZE SELECT id FROM big WHERE k = 7", true),
        ] {
            let off = sprig_sql::compat::explain::tree(plan, analyze, None).unwrap();
            for t in drawn(sql, plan, false).await {
                assert_eq!(t, off, "{sql}: the default stays MySQL's tree");
            }
            for t in drawn(sql, plan, true).await {
                assert_eq!(t.matches("Remote read").count(), 1, "{sql}: {t}");
                let line = t.lines().find(|l| l.contains("Remote read")).unwrap();
                assert_eq!(line.trim_start(), note, "{sql}: {t}");
                // One level under the table's iterator.
                let scan = t.lines().find(|l| l.contains("Table scan on big")).unwrap();
                let indent = |l: &str| l.len() - l.trim_start().len();
                assert_eq!(indent(line), indent(scan) + 4, "{sql}: {t}");
                assert_eq!(t.replace(&format!("{line}\n"), ""), off, "{sql}");
            }
        }
    }

    #[test]
    fn a_split_tables_shards_go_where_mysqls_partitions_are() {
        use sprig_proto_mysql::Value;
        // The engine's MariaDB-shaped row (11 columns), and with a last
        // `partitions` column (SE2465).
        let row: Vec<Option<&[u8]>> = vec![
            Some(b"1"),
            Some(b"SIMPLE"),
            Some(b"big"),
            Some(b"ALL"),
            None,
            None,
            None,
            None,
            Some(b"100"),
            Some(b"100.00"),
            Some(b"Using where"),
        ];
        let plain = explain_text(row.clone());
        assert_eq!(plain.len(), 12);
        assert_eq!(plain[3], None);
        assert_eq!(plain[2], Some(&b"big"[..]));
        assert_eq!(plain[4], Some(&b"ALL"[..]));
        let mut split = row;
        split.push(Some(b"shard2,shard3"));
        let out = explain_text(split);
        assert_eq!(out.len(), 12);
        assert_eq!(out[3], Some(&b"shard2,shard3"[..]));
        assert_eq!(out[11], Some(&b"Using where"[..]));
        // Binary rows (a prepared EXPLAIN).
        let b = |v: &str| Value::Bytes(bytes::Bytes::copy_from_slice(v.as_bytes()));
        let mut vals: Vec<Value> = (0..11).map(|i| b(&i.to_string())).collect();
        assert_eq!(explain_binary(vals.clone())[3], Value::Null);
        vals.push(b("shard4"));
        let out = explain_binary(vals);
        assert_eq!(out.len(), 12);
        assert_eq!(out[3], b("shard4"));
        assert_eq!(out[9], Value::Int(8));
    }

    #[test]
    fn functional_part_expressions_as_mysql_prints_them() {
        // MySQL 8.4.11's `STATISTICS.EXPRESSION`
        // and `SHOW INDEX` text for the same parts.
        let p = |v: &str| expr_value(v.as_bytes()).map(|b| String::from_utf8(b).unwrap());
        assert_eq!(p("`a` * 2 + 1").as_deref(), Some("((`a` * 2) + 1)"));
        assert_eq!(
            p("concat(`s`,'x')").as_deref(),
            Some("concat(`s`,_utf8mb4\\'x\\')")
        );
        assert_eq!(
            p("cast(json_unquote(json_extract(`data`,'$.\"some_key\"')) as signed)").as_deref(),
            Some("cast(json_unquote(json_extract(`data`,_utf8mb4\\'$.\"some_key\"\\')) as signed)")
        );
        assert_eq!(p("lower(`title`)"), None);
    }

    #[test]
    fn checks_and_collations_as_mysql_prints_them() {
        // MySQL 8.4.11's `CHECK_CONSTRAINTS.CHECK_CLAUSE` for
        // the gateway's (MariaDB 11.8.9's) text.
        let c = |v: &str| check_value(v.as_bytes()).map(|b| String::from_utf8(b).unwrap());
        assert_eq!(
            c("(`name` <> 'forbidden_string')").as_deref(),
            Some("(`name` <> _utf8mb4\\'forbidden_string\\')")
        );
        assert_eq!(
            c("(`a` * 2 + 1 > 0)").as_deref(),
            Some("(((`a` * 2) + 1) > 0)")
        );
        assert_eq!(c("(((`a` * 2) + 1) > 0)"), None);
        // `SHOW` values.
        let v = |col: &str, v: &str| {
            coll_value(col.as_bytes(), v.as_bytes()).map(|b| String::from_utf8(b).unwrap())
        };
        assert_eq!(
            v("Collation", "utf8mb4_uca1400_ai_ci").as_deref(),
            Some("utf8mb4_0900_ai_ci")
        );
        assert_eq!(v("Collation", "utf8mb4_bin"), None);
        assert_eq!(v("Collation", "A"), None);
        assert_eq!(
            v("Database Collation", "utf8mb4_uca1400_nopad_ai_ci").as_deref(),
            Some("utf8mb4_0900_ai_ci")
        );
        assert!(
            v(
                "Create Database",
                "CREATE DATABASE `d` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci */"
            )
            .is_some_and(|t| t.ends_with("utf8mb4_0900_ai_ci */ /*!80016 DEFAULT ENCRYPTION='N' */"))
        );
    }
}
