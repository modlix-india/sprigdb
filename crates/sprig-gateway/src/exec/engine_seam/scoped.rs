//! Variables set for one statement, and `sql_select_limit` (SE1560,
//! SE1561).
//!
//! | Statement | Done as |
//! |---|---|
//! | `SET STATEMENT v = x [, w = y ...] FOR <statement>` (3307) | `SET v = x, w = y` (its errors answer), then the statement, then each variable the `SET` changed back to its value before (even when the statement set it itself, as MariaDB does) |
//! | a statement with `/*+ SET_VAR(v = x) */` or `/*+ MAX_EXECUTION_TIME(n) */` (`SELECT` only) after its first word (3306) | the same, the hint's items out of the statement |
//! | `SET STATEMENT autocommit \| character_set_client \| ... = x FOR ...` | MariaDB's 1971 |
//! | prepared: `COM_STMT_PREPARE` of `SET STATEMENT ... FOR s` | `s` prepared; each execute sets and puts back the variables around it |
//! | a top-level `SELECT`, `WITH`, `VALUES`, `TABLE` or `SHOW` with no `LIMIT` of its own, while `sql_select_limit` is below its default | the first `sql_select_limit` rows (subqueries, derived tables, `INSERT ... SELECT`, `CREATE ... SELECT`, `EXPLAIN` and stored routines' statements are not limited, as on both servers) |
//! | any client statement while `sql_notes = 0` | its notes out of the diagnostics area and of the OK's or end of rows' count (SE1563) |
//! | any client statement once the session set `session_track_schema` or `session_track_system_variables` | its OK's session tracking without the schema (`OFF`) or the variables not listed (SE1563) |
//!
//! On 3306 a client's own `SET STATEMENT` stays MySQL's syntax error.

use async_trait::async_trait;
use bytes::Bytes;
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::ColumnDef;
use sprig_proto_mysql::packets::{OkPacket, SessionChange};
use sprig_sql::lex::{self, LexOptions, Token, TokenKind};

use super::super::PassSession;
use super::super::tenant::Step;
use crate::pipeline::{EndOfRows, ExecCtx, ResultSink, RowFormat, RowValues, Wire};

/// Variables MariaDB 11.8 refuses in `SET STATEMENT` (1971), as observed
/// on mariadb:11.8 (the others it takes, `tx_isolation` and
/// `last_insert_id` among them).
const NOT_SCOPED: &[&str] = &[
    "autocommit",
    "character_set_client",
    "character_set_connection",
    "character_set_filesystem",
    "collation_connection",
    "interactive_timeout",
    "wait_timeout",
    "profiling",
    "profiling_history_size",
    "sql_log_off",
    "skip_replication",
    "query_cache_type",
];

/// A statement run with variables set for it alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::exec) struct Scoped {
    /// `SET v = x, ...`: the assignments as a session statement.
    pub set: Bytes,
    /// The statement.
    pub inner: Bytes,
}

fn sig(sql: &[u8], opts: LexOptions) -> Option<Vec<Token>> {
    Some(
        lex::lex(sql, &opts)
            .ok()?
            .into_iter()
            .filter(|t| !t.kind.is_trivia())
            .collect(),
    )
}

fn is_word(t: Option<&Token>, sql: &[u8], w: &str) -> bool {
    t.is_some_and(|t| t.kind == TokenKind::Word && t.bytes(sql).eq_ignore_ascii_case(w.as_bytes()))
}

fn punct(t: &Token, sql: &[u8], p: &[u8]) -> bool {
    t.kind == TokenKind::Punct && t.bytes(sql) == p
}

/// The 1971 MariaDB answers for a variable `SET STATEMENT` can't set.
fn not_scoped(var: &str) -> SprigError {
    SprigError::standard(
        1971,
        *b"42000",
        format!("The system variable {var} cannot be set in SET STATEMENT."),
    )
}

/// `SET STATEMENT <assignments> FOR <statement>` split; `None` for another
/// statement or a shape the servers refuse as a syntax error (the usual
/// path answers it); `Err` for a variable MariaDB refuses there.
pub(in crate::exec) fn split(sql: &[u8], opts: LexOptions) -> Option<Result<Scoped>> {
    if sql.len() < 13
        || !sql[..sql.len().min(64)]
            .to_ascii_lowercase()
            .windows(9)
            .any(|w| w == b"statement")
    {
        return None;
    }
    let t = sig(sql, opts)?;
    if !is_word(t.first(), sql, "SET") || !is_word(t.get(1), sql, "STATEMENT") {
        return None;
    }
    // The assignments end at the first `FOR` outside parentheses.
    let mut depth = 0i32;
    let mut for_at = None;
    for (j, tk) in t.iter().enumerate().skip(2) {
        if punct(tk, sql, b"(") {
            depth += 1;
        } else if punct(tk, sql, b")") {
            depth -= 1;
        } else if depth == 0 && is_word(Some(tk), sql, "FOR") {
            for_at = Some(j);
            break;
        }
    }
    // MariaDB's 1064 for a shape it can't read, quoting from where it
    // stopped.
    let syntax = |at: Option<&Token>| {
        let near: String = at
            .map_or("", |x| {
                std::str::from_utf8(&sql[x.start as usize..]).unwrap_or("")
            })
            .trim_end_matches(';')
            .chars()
            .take(80)
            .collect();
        Some(Err(SprigError::standard(
            1064,
            *b"42000",
            format!(
                "You have an error in your SQL syntax; check the manual that corresponds to your \
                 MariaDB server version for the right syntax to use near '{near}' at line 1"
            ),
        )))
    };
    // The first item: a scope word, `NAMES`, a user or `@@` variable is
    // read no further.
    if let Some(first) = t.get(2) {
        let w = String::from_utf8_lossy(first.bytes(sql)).to_ascii_lowercase();
        let op_next = t
            .get(3)
            .is_some_and(|o| o.kind == TokenKind::Op && matches!(o.bytes(sql), b"=" | b":="));
        if matches!(first.kind, TokenKind::UserVar | TokenKind::SysVar) {
            return syntax(Some(first));
        }
        if first.kind == TokenKind::Word
            && (matches!(w.as_str(), "session" | "global" | "local")
                || (matches!(w.as_str(), "names" | "character" | "charset") && !op_next))
        {
            return syntax(t.get(3));
        }
    }
    let for_at = for_at?;
    if for_at < 5 {
        return None;
    }
    let Some(inner) = t.get(for_at + 1).filter(|x| !punct(x, sql, b";")) else {
        return syntax(None);
    };
    // Each assignment: a plain variable name, `=` or `:=`, a value.
    let mut start = 2;
    depth = 0;
    for j in 2..=for_at {
        let end_here = j == for_at || (depth == 0 && punct(&t[j], sql, b","));
        if j < for_at {
            if punct(&t[j], sql, b"(") {
                depth += 1;
            } else if punct(&t[j], sql, b")") {
                depth -= 1;
            }
        }
        if !end_here {
            continue;
        }
        let name = &t[start];
        let op = t.get(start + 1)?;
        if name.kind != TokenKind::Word
            || !(op.kind == TokenKind::Op && matches!(op.bytes(sql), b"=" | b":="))
            || start + 2 >= j
        {
            return None;
        }
        let var = String::from_utf8_lossy(name.bytes(sql)).to_ascii_lowercase();
        if NOT_SCOPED.contains(&var.as_str()) {
            return Some(Err(not_scoped(&var)));
        }
        start = j + 1;
    }
    let list = &sql[t[2].start as usize..t[for_at - 1].end as usize];
    let mut set = b"SET ".to_vec();
    set.extend_from_slice(list);
    Some(Ok(Scoped {
        set: Bytes::from(set),
        inner: Bytes::copy_from_slice(&sql[inner.start as usize..]),
    }))
}

/// 3306: a statement's `SET_VAR` and `MAX_EXECUTION_TIME` hints as a
/// [`Scoped`] (`sprig_sql::compat::setvar::rewrite_hints`), the hint's
/// items out of the statement.
pub(in crate::exec) fn hints(sql: &[u8], opts: LexOptions) -> Option<Scoped> {
    let text = sprig_sql::compat::setvar::rewrite_hints(sql, &opts)?;
    // A hint naming a variable `SET STATEMENT` can't take is ignored, as
    // MySQL ignores a hint it can't apply.
    split(&text, opts)?.ok()
}

/// The session's values a `SET` may change, as they were before it.
#[derive(Debug)]
pub(in crate::exec) struct Saved {
    vars: crate::session::vars::SessionVars,
    lock_wait: Option<u64>,
    results_from: crate::engine::meta::ResultsFrom,
    /// What the `SET` changed: the variables (session's, gateway's), and
    /// the other fields.
    changed: Option<Changed>,
}

/// What a scoped `SET` changed.
#[derive(Debug, Default)]
#[allow(clippy::struct_excessive_bools)] // one per kind of session value
struct Changed {
    vars: Vec<String>,
    gateway_vars: Vec<String>,
    sql_mode: bool,
    collation: bool,
    lock_wait: bool,
    results_set: bool,
}

/// The keys whose values differ between `a` and `b`.
fn differ(
    a: &std::collections::BTreeMap<String, String>,
    b: &std::collections::BTreeMap<String, String>,
) -> Vec<String> {
    a.keys()
        .chain(b.keys())
        .filter(|k| a.get(*k) != b.get(*k))
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// A sink that passes everything on but keeps the statement's final OK.
struct HoldOk<'a> {
    inner: &'a mut dyn ResultSink,
    ok: bool,
}

#[async_trait]
impl ResultSink for HoldOk<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }
    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.inner.begin_rows(columns, format).await
    }
    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        self.inner.row(values).await
    }
    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        self.inner.raw_row(payload).await
    }
    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        self.inner.end_rows(end).await
    }
    async fn ok(&mut self, _ok: OkPacket) -> Result<()> {
        self.ok = true;
        Ok(())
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
        self.ok || self.inner.finished()
    }
}

/// The final OK or end of rows a [`ClientSink`] holds.
enum Held {
    Ok(OkPacket),
    End(EndOfRows),
}

/// A client statement's sink: at most `left` rows of its results
/// (`sql_select_limit`, SE1561), and with `sql_notes = 0` its final OK or
/// end of rows held until the notes are out of its count (SE1563).
pub(in crate::exec) struct ClientSink<'a> {
    inner: &'a mut dyn ResultSink,
    left: Option<u64>,
    hold: bool,
    held: Option<Held>,
    track: Option<Track>,
}

/// What the session asked session tracking to report (SE1563): the schema
/// (`session_track_schema`), and the variables
/// (`session_track_system_variables`; `None`: `*`).
#[derive(Debug, Clone)]
pub(in crate::exec) struct Track {
    schema: bool,
    vars: Option<Vec<String>>,
}

impl Track {
    /// An OK's session changes without those the session doesn't track.
    fn filter(&self, ok: &mut OkPacket) {
        if ok.session_state.is_empty() {
            return;
        }
        let Ok(changes) = ok.session_changes() else {
            return;
        };
        let kept: Vec<SessionChange> = changes
            .into_iter()
            .filter(|c| match c {
                SessionChange::Schema(_) => self.schema,
                SessionChange::SystemVariable { name, .. } => self.vars.as_ref().is_none_or(|v| {
                    let n = String::from_utf8_lossy(name).to_ascii_lowercase();
                    v.contains(&n)
                }),
                _ => true,
            })
            .collect();
        ok.set_session_changes(&kept);
    }
}

impl<'a> ClientSink<'a> {
    pub(in crate::exec) fn new(
        inner: &'a mut dyn ResultSink,
        limit: Option<u64>,
        hold: bool,
    ) -> Self {
        Self {
            inner,
            left: limit,
            hold,
            held: None,
            track: None,
        }
    }

    /// With the session's tracking rules.
    pub(in crate::exec) fn with_track(mut self, track: Option<Track>) -> Self {
        self.track = track;
        self
    }

    fn take(&mut self) -> bool {
        match &mut self.left {
            None => true,
            Some(0) => false,
            Some(n) => {
                *n -= 1;
                true
            }
        }
    }

    /// Sends the held OK or end of rows, `notes` fewer conditions counted.
    pub(in crate::exec) async fn release(&mut self, notes: u16) -> Result<()> {
        match self.held.take() {
            Some(Held::Ok(mut ok)) => {
                ok.warnings = ok.warnings.saturating_sub(notes);
                self.inner.ok(ok).await
            }
            Some(Held::End(mut end)) => {
                end.warnings = end.warnings.saturating_sub(notes);
                self.inner.end_rows(end).await
            }
            None => Ok(()),
        }
    }
}

#[async_trait]
impl ResultSink for ClientSink<'_> {
    fn wire(&self) -> Wire {
        self.inner.wire()
    }
    async fn begin_rows(&mut self, columns: &[ColumnDef], format: RowFormat) -> Result<()> {
        self.inner.begin_rows(columns, format).await
    }
    async fn begin_rows_raw(&mut self, defs: &[Bytes], format: RowFormat) -> Result<()> {
        self.inner.begin_rows_raw(defs, format).await
    }
    async fn row(&mut self, values: RowValues<'_>) -> Result<()> {
        if self.take() {
            self.inner.row(values).await
        } else {
            Ok(())
        }
    }
    async fn raw_row(&mut self, payload: Bytes) -> Result<()> {
        if self.take() {
            self.inner.raw_row(payload).await
        } else {
            Ok(())
        }
    }
    async fn end_rows(&mut self, end: EndOfRows) -> Result<()> {
        if self.hold {
            self.held = Some(Held::End(end));
            return Ok(());
        }
        self.inner.end_rows(end).await
    }
    async fn ok(&mut self, mut ok: OkPacket) -> Result<()> {
        if let Some(t) = &self.track {
            t.filter(&mut ok);
        }
        if self.hold {
            self.held = Some(Held::Ok(ok));
            return Ok(());
        }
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
        self.held.is_some() || self.inner.finished()
    }
}

/// Whether `sql_select_limit` limits `sql`: a top-level `SELECT`, `WITH`,
/// `VALUES`, `TABLE` or `SHOW` (not `SHOW WARNINGS` / `ERRORS`, which keep
/// their own) with no `LIMIT` of its own at the top (the whole statement's
/// parentheses aside) and no `INTO`. Observed on both servers: subqueries,
/// derived tables and `INSERT ... SELECT` are never limited; `EXPLAIN` is
/// left as it is.
#[must_use]
pub(in crate::exec) fn limited(sql: &[u8], opts: LexOptions) -> bool {
    let Some(mut t) = sig(sql, opts) else {
        return false;
    };
    if t.last().is_some_and(|l| punct(l, sql, b";")) {
        t.pop();
    }
    // The whole statement in parentheses: its own LIMIT counts.
    let mut body: &[Token] = &t;
    while body.len() >= 2 && punct(&body[0], sql, b"(") && closes_at_end(body, sql) {
        body = &body[1..body.len() - 1];
    }
    // `(SELECT ...) UNION ...`: the first word after the parentheses.
    let first = body.iter().find(|x| !punct(x, sql, b"("));
    let show = is_word(first, sql, "SHOW");
    if !(is_word(first, sql, "SELECT")
        || is_word(first, sql, "WITH")
        || is_word(first, sql, "VALUES")
        || is_word(first, sql, "TABLE")
        || show)
    {
        return false;
    }
    if show {
        let next = body.get(1);
        if is_word(next, sql, "WARNINGS")
            || is_word(next, sql, "ERRORS")
            || is_word(next, sql, "COUNT")
        {
            return false;
        }
    }
    let mut depth = 0i32;
    for tk in body {
        if punct(tk, sql, b"(") {
            depth += 1;
        } else if punct(tk, sql, b")") {
            depth -= 1;
        } else if depth == 0 && (is_word(Some(tk), sql, "LIMIT") || is_word(Some(tk), sql, "INTO"))
        {
            return false;
        }
    }
    true
}

/// `t[0]` is `(` and its `)` is the last token.
fn closes_at_end(t: &[Token], sql: &[u8]) -> bool {
    let mut depth = 0i32;
    for (j, tk) in t.iter().enumerate() {
        if punct(tk, sql, b"(") {
            depth += 1;
        } else if punct(tk, sql, b")") {
            depth -= 1;
            if depth == 0 {
                return j == t.len() - 1;
            }
        }
    }
    false
}

impl PassSession {
    /// `sql_notes = 0`: notes are left out of the statements' conditions.
    pub(in crate::exec) fn notes_off(&self) -> bool {
        self.sv()
            .and_then(|v| v.vars.get("sql_notes"))
            .is_some_and(|v| v.eq_ignore_ascii_case("OFF"))
    }

    /// Takes the notes out of the session's diagnostics area (`sql_notes =
    /// 0`, SE1563): how many there were.
    pub(in crate::exec) fn drop_notes(&mut self) -> u16 {
        let Some(area) = self
            .tenant
            .as_deref_mut()
            .and_then(|ts| ts.warnings.as_mut())
        else {
            return 0;
        };
        let before = area.len();
        area.retain(|w| w.level != "Note");
        u16::try_from(before - area.len()).unwrap_or(u16::MAX)
    }

    /// The session's tracking rules, once it set `session_track_schema`
    /// or `session_track_system_variables` (SE1563); `None` before.
    pub(in crate::exec) fn tracking(&self) -> Option<Track> {
        let g = &self.sv()?.gateway_vars;
        let schema = g.get("session_track_schema");
        let list = g.get("session_track_system_variables");
        if schema.is_none() && list.is_none() {
            return None;
        }
        let list = list.map_or_else(
            || {
                if self.persona == sprig_proto_mysql::Persona::MySql84 {
                    "time_zone,autocommit,character_set_client,character_set_results,character_set_connection"
                } else {
                    "autocommit,character_set_client,character_set_connection,character_set_results,redirect_url,time_zone"
                }
                .to_owned()
            },
            Clone::clone,
        );
        let vars = if list.split(',').any(|v| v.trim() == "*") {
            None
        } else {
            Some(
                list.split(',')
                    .map(|v| v.trim().to_ascii_lowercase())
                    .filter(|v| !v.is_empty())
                    .collect(),
            )
        };
        Some(Track {
            schema: schema.is_none_or(|v| v.eq_ignore_ascii_case("ON")),
            vars,
        })
    }

    /// The session's `sql_select_limit`, when below its default.
    pub(in crate::exec) fn select_limit(&self) -> Option<u64> {
        let v = self.sv()?.vars.get("sql_select_limit")?;
        v.trim().parse::<u64>().ok().filter(|n| *n < u64::MAX)
    }

    /// The scoped form of a statement: MariaDB's `SET STATEMENT` on 3307,
    /// the hints on 3306.
    pub(in crate::exec) fn scoped_split(&self, sql: &[u8]) -> Option<Result<Scoped>> {
        let (lex, _) = self.lex_opts();
        if self.persona == sprig_proto_mysql::Persona::MySql84 {
            hints(sql, lex).map(Ok)
        } else {
            split(sql, lex)
        }
    }

    /// Runs `set` (a `SET` statement) for a statement that follows: `Ok`
    /// with what to put back afterwards ([`Self::scoped_leave`]), or the
    /// step of its error (answered).
    pub(in crate::exec) async fn scoped_enter(
        &mut self,
        cx: &mut ExecCtx<'_>,
        set: &Bytes,
        out: &mut dyn ResultSink,
    ) -> Result<std::result::Result<Saved, Step>> {
        let mut saved = Saved {
            vars: self.sv_init(cx).clone(),
            lock_wait: self.eng.lock_wait,
            results_from: self.eng.results_from.clone(),
            changed: None,
        };
        let mut hold = HoldOk {
            inner: out,
            ok: false,
        };
        let step = Box::pin(self.tenant_text(
            cx,
            set,
            &sprig_proto_mysql::command::QueryAttrs::default(),
            false,
            RowFormat::Text,
            &mut hold,
        ))
        .await?;
        if step.errored || !hold.ok {
            // Whatever the failed list set goes back too.
            self.scoped_leave(cx, saved);
            return Ok(Err(Step {
                errored: true,
                ..step
            }));
        }
        let now = self.sv_init(cx).clone();
        let b = &saved.vars;
        saved.changed = Some(Changed {
            vars: differ(&b.vars, &now.vars),
            gateway_vars: differ(&b.gateway_vars, &now.gateway_vars),
            sql_mode: b.client_sql_mode != now.client_sql_mode
                || b.pending_sql_mode != now.pending_sql_mode,
            collation: b.client_collation != now.client_collation
                || b.login_charset != now.login_charset,
            lock_wait: saved.lock_wait != self.eng.lock_wait,
            results_set: saved.results_from != self.eng.results_from,
        });
        Ok(Ok(saved))
    }

    /// Puts back each variable the scoped `SET` changed, to its value
    /// before it (whatever the statement did to it meanwhile, as MariaDB
    /// does); after a failed `SET`, everything as it was.
    pub(in crate::exec) fn scoped_leave(&mut self, cx: &ExecCtx<'_>, saved: Saved) {
        let Saved {
            vars: before,
            lock_wait,
            results_from,
            changed,
        } = saved;
        let all = changed.is_none();
        let c = changed.unwrap_or_default();
        if all || c.lock_wait {
            self.eng.lock_wait = lock_wait;
        }
        if all || c.results_set {
            self.eng.results_from = results_from;
        }
        let now = self.sv_init(cx);
        if all {
            now.vars = before.vars;
            now.gateway_vars = before.gateway_vars;
        } else {
            for (keys, from, to) in [
                (&c.vars, &before.vars, &mut now.vars),
                (&c.gateway_vars, &before.gateway_vars, &mut now.gateway_vars),
            ] {
                for k in keys {
                    match from.get(k) {
                        Some(v) => {
                            to.insert(k.clone(), v.clone());
                        }
                        None => {
                            to.remove(k);
                        }
                    }
                }
            }
        }
        if all || c.sql_mode {
            now.client_sql_mode = before.client_sql_mode;
            now.pending_sql_mode = before.pending_sql_mode;
        }
        if all || c.collation {
            now.client_collation = before.client_collation;
            now.login_charset = before.login_charset;
        }
        self.eng.stale();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(sql: &str) -> Option<std::result::Result<(String, String), u16>> {
        split(sql.as_bytes(), LexOptions::mariadb()).map(|r| {
            r.map(|s| {
                (
                    String::from_utf8(s.set.to_vec()).unwrap(),
                    String::from_utf8(s.inner.to_vec()).unwrap(),
                )
            })
            .map_err(|e| e.protocol().mysql_errno)
        })
    }

    #[test]
    fn set_statement_splits() {
        assert_eq!(
            s("SET STATEMENT max_statement_time=1 FOR SELECT 1"),
            Some(Ok(("SET max_statement_time=1".into(), "SELECT 1".into())))
        );
        assert_eq!(
            s(
                "set statement sql_select_limit = 2, sql_mode = (SELECT 'a' FOR UPDATE) for select * from t for update"
            ),
            Some(Ok((
                "SET sql_select_limit = 2, sql_mode = (SELECT 'a' FOR UPDATE)".into(),
                "select * from t for update".into()
            )))
        );
        assert_eq!(
            s("SET STATEMENT a=1 FOR SET STATEMENT b=2 FOR SELECT 1"),
            Some(Ok((
                "SET a=1".into(),
                "SET STATEMENT b=2 FOR SELECT 1".into()
            )))
        );
        assert_eq!(
            s("SET STATEMENT autocommit=0 FOR SELECT 1"),
            Some(Err(1971))
        );
        assert_eq!(
            s("SET STATEMENT x=1, Character_Set_Client=latin1 FOR SELECT 1"),
            Some(Err(1971))
        );
        // MariaDB's syntax errors.
        assert_eq!(s("SET STATEMENT sql_select_limit=1 FOR"), Some(Err(1064)));
        assert_eq!(s("SET STATEMENT SESSION a=1 FOR SELECT 1"), Some(Err(1064)));
        assert_eq!(s("SET STATEMENT @x=1 FOR SELECT 1"), Some(Err(1064)));
        assert_eq!(
            s("SET STATEMENT NAMES latin1 FOR SELECT 1"),
            Some(Err(1064))
        );
        assert_eq!(s("SET STATEMENT a= FOR SELECT 1"), None);
        assert_eq!(s("SET sql_select_limit=1"), None);
        assert_eq!(s("SELECT 1"), None);
    }

    #[test]
    fn mysql_hints_become_scoped() {
        let h = |sql: &str| {
            hints(sql.as_bytes(), LexOptions::mysql84()).map(|s| {
                (
                    String::from_utf8(s.set.to_vec()).unwrap(),
                    String::from_utf8(s.inner.to_vec()).unwrap(),
                )
            })
        };
        assert_eq!(
            h("SELECT /*+ MAX_EXECUTION_TIME(500) */ SLEEP(2)"),
            Some((
                "SET max_execution_time=500".into(),
                "SELECT  SLEEP(2)".into()
            ))
        );
        assert_eq!(
            h("SELECT /*+ SET_VAR(sql_select_limit=1) BKA(t) */ a FROM t"),
            Some((
                "SET sql_select_limit=1".into(),
                "SELECT /*+ BKA(t) */ a FROM t".into()
            ))
        );
        assert_eq!(h("SELECT /*+ BKA(t) */ a FROM t"), None);
        assert_eq!(h("SELECT a FROM t"), None);
    }

    #[test]
    fn what_sql_select_limit_limits() {
        let l = |sql: &str| limited(sql.as_bytes(), LexOptions::mariadb());
        assert!(l("SELECT * FROM t"));
        assert!(l("select a from t where a in (select a from t limit 1)"));
        assert!(l("(SELECT a FROM t LIMIT 1) UNION (SELECT a FROM t)"));
        assert!(l("WITH c AS (SELECT 1 LIMIT 1) SELECT * FROM c"));
        assert!(l("SHOW DATABASES"));
        assert!(l("SHOW VARIABLES LIKE 'x%';"));
        assert!(l("VALUES (1),(2)"));
        assert!(l("TABLE t"));
        assert!(!l("SELECT a FROM t LIMIT 3"));
        assert!(!l("(SELECT a FROM t ORDER BY a LIMIT 4)"));
        assert!(!l("SELECT a FROM t UNION SELECT b FROM u LIMIT 3"));
        assert!(!l("SELECT a FROM t INTO @x"));
        assert!(!l("INSERT INTO t SELECT * FROM u"));
        assert!(!l("CREATE TABLE t AS SELECT 1"));
        assert!(!l("EXPLAIN SELECT 1"));
        assert!(!l("SHOW WARNINGS"));
        assert!(!l("CALL p()"));
        assert!(!l("UPDATE t SET a = 1"));
    }
}
