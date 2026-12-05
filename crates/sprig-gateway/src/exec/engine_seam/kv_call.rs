//! Key-value writes in SQL (SE1819, SE1920–SE1925): `CALL sprig.kv_*`
//! procedures that write Redis databases (`redis.db<n>`) and `KeyValue`
//! namespaces, for SDSQL on port 54726 and every SQL port.
//!
//! ```text
//! CALL sprig.kv_set(target, key, value [, ttl_ms [, 'nx' | 'xx']])
//!      sprig.kv_del(target, key [, key ...])
//!      sprig.kv_expire(target, key, ttl_ms [, 'nx' | 'xx' | 'gt' | 'lt'])
//!      sprig.kv_expireat(target, key, unix_ms [, 'nx' | 'xx' | 'gt' | 'lt'])
//!      sprig.kv_persist(target, key)
//!      sprig.kv_incr(target, key [, by])          sprig.kv_incrbyfloat(target, key, by)
//!      sprig.kv_append(target, key, value)
//!      sprig.kv_hset(target, key, field, value [, field, value ...])
//!      sprig.kv_hdel(target, key, field [, field ...])
//!      sprig.kv_hincr(target, key, field [, by])
//!      sprig.kv_lpush | kv_rpush(target, key, item [, item ...])
//!      sprig.kv_lpop | kv_rpop(target, key [, count])
//!      sprig.kv_sadd | kv_srem(target, key, member [, member ...])
//!      sprig.kv_zadd(target, key, score, member [, score, member ...])
//!      sprig.kv_zrem(target, key, member [, member ...])
//!      sprig.kv_zincr(target, key, by, member)
//! ```
//!
//! - **Target**: a string naming the table SQL reads the data as:
//!   `'redis.db3'` (or `'db3'` while the current database is
//!   `redis.logical_database`) for Redis database 3, `'app.sessions'` (or
//!   `'sessions'` in database `app`) for a namespace. A namespace nobody
//!   wrote is made, as the API's `Put` makes it (`CREATE` needed).
//! - **Arguments** are expressions, evaluated by the session (`SELECT
//!   <args>`), so columns of a subquery, `?` parameters (prepared) and
//!   functions work; values travel as bytes. NULL is refused where Redis
//!   has no NULL (keys, values, members); an optional argument that is NULL
//!   is left out.
//! - **The command** each procedure stands for (`SET ... PX ... NX`,
//!   `PEXPIRE`, `INCRBY`, `HSET`, `LPUSH`, `ZADD` ...) runs through the
//!   Redis listener's command code (`redis::sqlcall`), so versions, element
//!   counts, expiry, types and keyspace events are what a Redis client's
//!   command leaves.
//! - **Rights**: as the command needs on port 6379 (a write: `INSERT`,
//!   `UPDATE` and `DELETE`), on the target's table or its database; else
//!   1142. Row-level security per key (SE1430) applies as on port 6379.
//! - **Transactions**: inside the session's transaction the command joins
//!   it (its keys stay locked until the end; a rollback undoes it; reads of
//!   `redis.db<n>` in the transaction see it). Outside, it commits at once,
//!   as a Redis command does.
//! - **Answer**: a result set with one column, `reply`: the command's
//!   reply (`'OK'` or NULL for `kv_set`, a count, the new value, the
//!   popped items one per row). A Redis error is an SQL error: 39730 for a
//!   wrong type, the `ER_SPRIG_*` it names, else 39724 with Redis's text.

use bytes::Bytes;
use sprig_auth::authz::Action;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::txn::{LockMode, Wait};
use sprig_proto_mysql::{ColumnDef, StatusFlags};
use sprig_proto_redis::Frame;

use super::{PassSession, Start, XaPhase, session};
use crate::exec::tenant::Step;
use crate::pipeline::{
    EndOfRows, ExecCtx, ExecSummary, ResultSink, RowFormat, RowValues, SessionExec as _,
};
use crate::redis::sqlcall::{self, InSession, SqlCaller, Target};

/// How a procedure's reply reads as a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// `'OK'`, or NULL when a condition kept the write from happening.
    Status,
    /// A number.
    Int,
    /// Bytes (a value, an item), or NULL.
    Bytes,
}

/// One procedure: its name, the arguments it takes after the target (the
/// most, `usize::MAX` for a list; `pairs`: the list comes in pairs after
/// the key), and its reply's shape.
#[derive(Debug, Clone, Copy)]
struct Proc {
    name: &'static str,
    min: usize,
    max: usize,
    pairs: bool,
    shape: Shape,
}

const MANY: usize = usize::MAX;

const PROCS: &[Proc] = &[
    p("kv_set", 2, 4, false, Shape::Status),
    p("kv_del", 1, MANY, false, Shape::Int),
    p("kv_expire", 2, 3, false, Shape::Int),
    p("kv_expireat", 2, 3, false, Shape::Int),
    p("kv_persist", 1, 1, false, Shape::Int),
    p("kv_incr", 1, 2, false, Shape::Int),
    p("kv_incrbyfloat", 2, 2, false, Shape::Bytes),
    p("kv_append", 2, 2, false, Shape::Int),
    p("kv_hset", 3, MANY, true, Shape::Int),
    p("kv_hdel", 2, MANY, false, Shape::Int),
    p("kv_hincr", 2, 3, false, Shape::Int),
    p("kv_lpush", 2, MANY, false, Shape::Int),
    p("kv_rpush", 2, MANY, false, Shape::Int),
    p("kv_lpop", 1, 2, false, Shape::Bytes),
    p("kv_rpop", 1, 2, false, Shape::Bytes),
    p("kv_sadd", 2, MANY, false, Shape::Int),
    p("kv_srem", 2, MANY, false, Shape::Int),
    p("kv_zadd", 3, MANY, true, Shape::Int),
    p("kv_zrem", 2, MANY, false, Shape::Int),
    p("kv_zincr", 3, 3, false, Shape::Bytes),
];

const fn p(name: &'static str, min: usize, max: usize, pairs: bool, shape: Shape) -> Proc {
    Proc {
        name,
        min,
        max,
        pairs,
        shape,
    }
}

/// A `CALL sprig.kv_*(...)`: the procedure and its argument texts (the
/// target first).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::exec) struct KvCall {
    proc_name: &'static str,
    args: Vec<String>,
}

impl KvCall {
    fn proc(&self) -> Proc {
        PROCS
            .iter()
            .copied()
            .find(|p| p.name == self.proc_name)
            .unwrap_or(PROCS[0])
    }
}

fn strip_word<'a>(s: &'a str, w: &str) -> Option<&'a str> {
    let head = s.get(..w.len())?;
    if !head.eq_ignore_ascii_case(w) {
        return None;
    }
    let rest = &s[w.len()..];
    if rest.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_') {
        return None;
    }
    Some(rest)
}

/// Splits arguments at top-level commas (outside quotes, backquotes and
/// parentheses).
fn split_args(s: &str) -> Option<Vec<String>> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut depth = 0i32;
    let mut quote: Option<char> = None;
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            cur.push(c);
            if c == '\\' && q != '`' {
                if let Some(n) = chars.next() {
                    cur.push(n);
                }
            } else if c == q {
                if chars.peek() == Some(&q) {
                    cur.push(chars.next()?);
                } else {
                    quote = None;
                }
            }
            continue;
        }
        match c {
            '\'' | '"' | '`' => {
                quote = Some(c);
                cur.push(c);
            }
            '(' => {
                depth += 1;
                cur.push(c);
            }
            ')' => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
                cur.push(c);
            }
            ',' if depth == 0 => {
                out.push(std::mem::take(&mut cur).trim().to_owned());
            }
            _ => cur.push(c),
        }
    }
    if quote.is_some() || depth != 0 {
        return None;
    }
    let last = cur.trim();
    if !last.is_empty() || !out.is_empty() {
        out.push(last.to_owned());
    }
    if out.iter().any(String::is_empty) {
        return None;
    }
    Some(out)
}

/// `CALL sprig.kv_<name>(<args>)` (backquotes allowed around each name), or
/// `None`.
pub(in crate::exec) fn parse_call(sql: &str) -> Option<KvCall> {
    let s = sql.trim().trim_end_matches(';').trim();
    let rest = strip_word(s, "call")?.trim_start();
    let rest = rest
        .strip_prefix("`sprig`")
        .or_else(|| strip_word(rest, "sprig"))?;
    let rest = rest.trim_start().strip_prefix('.')?.trim_start();
    let end = rest.find(|c: char| c == '(' || c.is_whitespace())?;
    let (name, rest) = rest.split_at(end);
    let name = name.trim_matches('`').to_ascii_lowercase();
    let proc_name = PROCS.iter().find(|p| p.name == name)?.name;
    let inner = rest.trim().strip_prefix('(')?.strip_suffix(')')?;
    Some(KvCall {
        proc_name,
        args: split_args(inner)?,
    })
}

/// Whether `text` may be a key-value call (a cheap look before parsing).
fn mentions_kv(text: &[u8]) -> bool {
    text.windows(3).any(|w| {
        w[0].eq_ignore_ascii_case(&b'k') && w[1].eq_ignore_ascii_case(&b'v') && w[2] == b'_'
    })
}

/// 1318: the procedure's arguments don't fit it.
fn arg_error(name: &str, why: &str) -> SprigError {
    SprigError::standard(
        1318,
        *b"42000",
        format!("Incorrect arguments to PROCEDURE sprig.{name}: {why}"),
    )
}

/// The Redis command `proc` stands for, from its evaluated arguments
/// after the target (`vals[0]` is the key).
#[allow(clippy::too_many_lines)] // one arm per procedure
fn command(proc: Proc, vals: &[Option<Vec<u8>>]) -> Result<Vec<Bytes>> {
    let name = proc.name;
    let n = vals.len();
    if n < proc.min || n > proc.max {
        return Err(arg_error(name, "wrong number of arguments"));
    }
    if proc.pairs && !(n - 1).is_multiple_of(2) {
        return Err(arg_error(name, "the arguments after the key come in pairs"));
    }
    let need = |i: usize, what: &str| -> Result<Bytes> {
        vals.get(i)
            .cloned()
            .flatten()
            .map(Bytes::from)
            .ok_or_else(|| arg_error(name, &format!("{what} can't be NULL")))
    };
    let opt = |i: usize| vals.get(i).cloned().flatten().map(Bytes::from);
    let word = |b: &'static str| Bytes::from_static(b.as_bytes());
    let cond = |i: usize, allowed: &[&str]| -> Result<Option<Bytes>> {
        let Some(c) = opt(i) else {
            return Ok(None);
        };
        let lower = String::from_utf8_lossy(&c).to_ascii_lowercase();
        if allowed.contains(&lower.as_str()) {
            Ok(Some(Bytes::from(lower.to_ascii_uppercase())))
        } else {
            Err(arg_error(
                name,
                &format!("the condition is one of {}", allowed.join(", ")),
            ))
        }
    };
    let rest = |from: usize, what: &str| -> Result<Vec<Bytes>> {
        (from..n).map(|i| need(i, what)).collect()
    };
    let key = need(0, "the key")?;
    let mut c: Vec<Bytes> = Vec::with_capacity(n + 3);
    match name {
        "kv_set" => {
            c.extend([word("SET"), key, need(1, "the value")?]);
            if let Some(ttl) = opt(2) {
                c.extend([word("PX"), ttl]);
            }
            if let Some(w) = cond(3, &["nx", "xx"])? {
                c.push(w);
            }
        }
        "kv_expire" | "kv_expireat" => {
            let cmd = if name == "kv_expire" {
                "PEXPIRE"
            } else {
                "PEXPIREAT"
            };
            c.extend([word(cmd), key, need(1, "the expiry")?]);
            if let Some(w) = cond(2, &["nx", "xx", "gt", "lt"])? {
                c.push(w);
            }
        }
        "kv_incr" => {
            c.extend([word("INCRBY"), key, opt(1).unwrap_or_else(|| word("1"))]);
        }
        "kv_hincr" => {
            c.extend([
                word("HINCRBY"),
                key,
                need(1, "the field")?,
                opt(2).unwrap_or_else(|| word("1")),
            ]);
        }
        "kv_lpop" | "kv_rpop" => {
            c.extend([word(if name == "kv_lpop" { "LPOP" } else { "RPOP" }), key]);
            if let Some(count) = opt(1) {
                c.push(count);
            }
        }
        "kv_zincr" => {
            c.extend([
                word("ZINCRBY"),
                key,
                need(1, "the increment")?,
                need(2, "the member")?,
            ]);
        }
        _ => {
            let cmd = match name {
                "kv_del" => "DEL",
                "kv_persist" => "PERSIST",
                "kv_incrbyfloat" => "INCRBYFLOAT",
                "kv_append" => "APPEND",
                "kv_hset" => "HSET",
                "kv_hdel" => "HDEL",
                "kv_lpush" => "LPUSH",
                "kv_rpush" => "RPUSH",
                "kv_sadd" => "SADD",
                "kv_srem" => "SREM",
                "kv_zadd" => "ZADD",
                "kv_zrem" => "ZREM",
                _ => return Err(arg_error(name, "no such procedure")),
            };
            c.extend([word(cmd), key]);
            c.extend(rest(1, "an argument")?);
        }
    }
    Ok(c)
}

/// A Redis error reply as an SQL error.
fn reply_error(text: &[u8]) -> SprigError {
    let t = String::from_utf8_lossy(text).into_owned();
    // `SPRIG <NAME> <number> <message>` (sprig_redis::reply::sprig).
    if let Some(rest) = t.strip_prefix("SPRIG ") {
        let mut it = rest.splitn(3, ' ');
        let (_, num, msg) = (it.next(), it.next(), it.next().unwrap_or(""));
        if let Some(code) = num
            .and_then(|n| n.parse::<u16>().ok())
            .and_then(SprigCode::from_number)
        {
            return SprigError::new(code, msg.to_owned());
        }
    }
    if t.starts_with("WRONGTYPE") {
        return SprigError::new(SprigCode::KvWrongType, t);
    }
    if let Some(rest) = t.strip_prefix("TRYAGAIN ") {
        return SprigError::new(SprigCode::ShardBusy, rest.to_owned());
    }
    if t.starts_with("NOPERM") {
        return SprigError::standard(1142, *b"42000", t);
    }
    let msg = t.strip_prefix("ERR ").unwrap_or(&t).to_owned();
    SprigError::new(SprigCode::KvValueInvalid, msg)
}

/// The rows of reply `f` (its error as an SQL error).
fn rows(f: Frame) -> Result<Vec<Option<Vec<u8>>>> {
    Ok(match f {
        Frame::Error(e) => return Err(reply_error(&e)),
        Frame::Simple(b) | Frame::Bulk(b) | Frame::BigNumber(b) | Frame::Verbatim(_, b) => {
            vec![Some(b.to_vec())]
        }
        Frame::DoubleText(b) => vec![Some(b.to_vec())],
        Frame::Integer(i) => vec![Some(i.to_string().into_bytes())],
        Frame::Double(d) => vec![Some(
            sprig_proto_redis::num::reply_double_text(d).into_bytes(),
        )],
        Frame::Boolean(b) => vec![Some(if b { b"1".to_vec() } else { b"0".to_vec() })],
        Frame::Null(_) => vec![None],
        Frame::Array(xs) | Frame::Set(xs) | Frame::Push(xs) => {
            let mut out = Vec::with_capacity(xs.len());
            for x in xs {
                out.extend(rows(x)?);
            }
            out
        }
        Frame::Map(pairs) => {
            let mut out = Vec::with_capacity(pairs.len() * 2);
            for (k, v) in pairs {
                out.extend(rows(k)?);
                out.extend(rows(v)?);
            }
            out
        }
    })
}

/// The `reply` column of `shape`.
fn column(shape: Shape, collation: u16) -> ColumnDef {
    match shape {
        Shape::Int => {
            let mut c = crate::pipeline::int_column("reply", false);
            // A count, or NULL never: as `int_column` says, NOT NULL.
            c.length = 20;
            c
        }
        Shape::Status => crate::pipeline::text_column("reply", collation),
        Shape::Bytes => {
            // VARBINARY: values are bytes.
            let mut c = crate::pipeline::text_column("reply", crate::pipeline::BINARY_COLLATION);
            c.flags = sprig_proto_mysql::resultset::ColumnFlags::BINARY.bits();
            c.length = 16 << 20;
            c
        }
    }
}

impl PassSession {
    /// The key-value step of [`PassSession::tenant_text`]: `None` when the
    /// statement isn't a `CALL sprig.kv_*`.
    pub(in crate::exec) async fn tenant_kv(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        if ts.types.internal || !mentions_kv(text) {
            return Ok(None);
        }
        let Ok(sql) = std::str::from_utf8(text) else {
            return Ok(None);
        };
        let Some(call) = parse_call(sql) else {
            return Ok(None);
        };
        let r = Box::pin(self.kv_call(cx, &call)).await;
        let mut status = self.status();
        if more {
            status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        let values = match r {
            Ok(v) => v,
            Err(e) => return Ok(Some(self.fail(out, &e).await?)),
        };
        let col = column(call.proc().shape, cx.proto.collation);
        let mut bin;
        let out: &mut dyn ResultSink = if format == RowFormat::Binary {
            bin = crate::exec::search::ToBinary::new(out);
            &mut bin
        } else {
            out
        };
        out.begin_rows(std::slice::from_ref(&col), RowFormat::Text)
            .await?;
        for v in &values {
            out.row(RowValues::Text(&[v.as_deref()])).await?;
        }
        out.end_rows(EndOfRows {
            status,
            warnings: 0,
        })
        .await?;
        Ok(Some(Step {
            errored: false,
            status: Some(status),
        }))
    }

    /// `COM_STMT_PREPARE` of a `CALL sprig.kv_*`: kept as the client's
    /// text, run at each execute with the bound values written in as
    /// literals (as a prepared publish into a stream runs). `None` for any
    /// other statement.
    pub(in crate::exec) fn kv_prepare(&mut self, sql: &Bytes, charset: u16) -> Option<ExecSummary> {
        if !mentions_kv(sql) {
            return None;
        }
        let call = parse_call(std::str::from_utf8(sql).ok()?)?;
        let (lex, _) = self.lex_opts();
        let n = sprig_sql::lex::lex(sql, &lex)
            .map(|t| {
                t.iter()
                    .filter(|t| t.kind == sprig_sql::lex::TokenKind::Param)
                    .count()
            })
            .unwrap_or(0);
        let n = u16::try_from(n).ok()?;
        let columns = vec![column(call.proc().shape, charset)];
        let mut st = crate::exec::stmt::Stmt::deferred(sql.clone(), columns.clone());
        st.params = n;
        st.deferred_params = true;
        st.client = Some(sql.clone());
        let stmt = self.stmts.insert(st);
        metrics::gauge!("sprig_mysql_prepared_statements", "persona" => self.persona.as_str())
            .increment(1.0);
        Some(ExecSummary {
            status: None,
            prepared: Some(crate::pipeline::PreparedMeta {
                stmt,
                params: (0..n)
                    .map(|_| crate::pipeline::text_column("?", charset))
                    .collect(),
                columns,
                warnings: 0,
            }),
            db: None,
        })
    }

    /// The target a call's first argument names (see the module docs).
    fn kv_target(&self, name: &str, text: &str) -> Result<(Target, String, String)> {
        let lctn = self
            .tenant
            .as_deref()
            .is_some_and(crate::tenant::session::TenantSession::lower_case_table_names);
        let (db, table) = match text.split_once('.') {
            Some((d, t)) => (d.to_owned(), t.to_owned()),
            None => (
                self.current_logical()
                    .ok_or_else(|| SprigError::standard(1046, *b"3D000", "No database selected"))?,
                text.to_owned(),
            ),
        };
        let (home, databases) = crate::engine::redistable::home();
        let same_db = if lctn {
            db.eq_ignore_ascii_case(&home)
        } else {
            db == home
        };
        if same_db
            && let Some((n, rel)) = crate::engine::redistable::parse_name(&table, lctn, databases)
        {
            if rel != crate::engine::redistable::Rel::Keys {
                return Err(arg_error(
                    name,
                    &format!("name the Redis database's key table ('{db}.db{n}'), not '{table}'"),
                ));
            }
            return Ok((Target::Redis(n), db, table));
        }
        let ns = crate::http::kv::namespace(&db, &table)?;
        Ok((Target::Namespace(ns), db, table))
    }

    /// Runs `call`: its reply's rows.
    async fn kv_call(
        &mut self,
        cx: &mut ExecCtx<'_>,
        call: &KvCall,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let proc = call.proc();
        let name = proc.name;
        if call.args.len() < 2 {
            return Err(arg_error(name, "wrong number of arguments"));
        }
        // The arguments, evaluated by the session under the user's rights.
        let mut vals = {
            let c = self
                .run_checked(cx, &format!("SELECT {}", call.args.join(", ")), false)
                .await?;
            c.rows
                .into_iter()
                .next()
                .ok_or_else(|| arg_error(name, "the arguments gave no row"))?
        };
        let target_text = vals
            .first()
            .cloned()
            .flatten()
            .map(|t| String::from_utf8_lossy(&t).into_owned())
            .ok_or_else(|| arg_error(name, "the target can't be NULL"))?;
        vals.remove(0);
        let cmd = command(proc, &vals)?;
        let (target, db, table) = self.kv_target(name, target_text.trim())?;
        // The rights the command needs on port 6379, on the target's table
        // or its database.
        let lower = String::from_utf8_lossy(&cmd[0]).to_ascii_lowercase();
        let spec = sprig_redis::engine::lookup(&lower)
            .ok_or_else(|| SprigError::internal("a key-value call's command has no spec"))?;
        for r in sprig_redis::authz::need(&lower, &cmd, spec, true).rights() {
            let (action, verb) = match r {
                sprig_kv::sql::DbRight::Select => (Action::Select, "SELECT"),
                sprig_kv::sql::DbRight::Insert => (Action::Insert, "INSERT"),
                sprig_kv::sql::DbRight::Update => (Action::Update, "UPDATE"),
                sprig_kv::sql::DbRight::Delete => (Action::Delete, "DELETE"),
                _ => (Action::Drop, "DROP"),
            };
            if self.holds_privilege_on(action, &db, Some(&table)) != Some(true) {
                let (user, host) = self
                    .tenant
                    .as_deref()
                    .map(|t| (t.principal.user.clone(), t.principal.host.clone()))
                    .unwrap_or_default();
                return Err(SprigError::standard(
                    1142,
                    *b"42000",
                    format!(
                        "{verb} command denied to user '{user}'@'{host}' for table `{db}`.`{table}`"
                    ),
                ));
            }
        }
        let caller = {
            let ts = self
                .tenant
                .as_deref()
                .ok_or_else(|| SprigError::internal("no tenant"))?;
            SqlCaller {
                svc: std::sync::Arc::clone(ts.services()),
                principal: ts.principal.clone(),
                listener: cx.session.handle().listener(),
                generation: cx.session.listener_gen,
                peer: cx.session.peer,
                tls: cx.session.tls.clone(),
                claims: ts.rls.claims.clone(),
            }
        };
        let ran = self.kv_run(cx, &caller, &target, cmd).await?;
        rows(ran)
    }

    /// Runs `cmd` on `target`: inside the session's engine transaction
    /// when one is open (opened now under `autocommit = 0`), else on its
    /// own; its reply.
    async fn kv_run(
        &mut self,
        cx: &mut ExecCtx<'_>,
        caller: &SqlCaller,
        target: &Target,
        cmd: Vec<Bytes>,
    ) -> Result<Frame> {
        let sv = self.engine_vars(cx);
        if let Some(ph) = self.eng.txn.xa_phase()
            && ph != XaPhase::Active
        {
            return Err(Self::xa_refusal(ph, sv.mysql));
        }
        if !self.eng.txn.is_open() {
            if sv.read_only {
                return Err(session::read_only_transaction(sv.mysql));
            }
            if !sv.autocommit_off {
                // As a Redis command: its own batch, durable before the
                // reply.
                return Ok(sqlcall::run(caller, target, cmd, None).await?.reply);
            }
            // `autocommit = 0`: the call opens the transaction.
            let e = crate::engine::engine()?;
            self.eng
                .txn
                .begin(e, sv.opts, sv.read_only, Start::default())?;
        }
        if self.eng.txn.read_only() {
            return Err(session::read_only_transaction(sv.mysql));
        }
        let Some(tx) = self.eng.txn.statement() else {
            return Err(SprigError::internal("engine: no open transaction"));
        };
        tx.set_env(sv.env);
        tx.begin_statement();
        let lock = tx.row_lock_request(LockMode::Exclusive, Wait::Block);
        let r = sqlcall::run(
            caller,
            target,
            cmd,
            Some(InSession {
                txn: tx.engine_txn(),
                lock,
            }),
        )
        .await;
        let out = match r {
            Ok(ran) => {
                if ran.reply.is_error() {
                    // A refused command wrote nothing; make sure.
                    tx.rollback_statement();
                } else if let Some(h) = ran.held {
                    tx.keep_until_end(Box::new(h));
                }
                Ok(ran.reply)
            }
            Err(e) => {
                tx.rollback_statement();
                Err(e)
            }
        };
        let open = tx.is_open();
        self.eng.txn.statement_done();
        if !open {
            // A deadlock or a full lock table ended the transaction.
            let _ = self.eng.txn.rollback();
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vals(v: &[Option<&str>]) -> Vec<Option<Vec<u8>>> {
        v.iter().map(|x| x.map(|s| s.as_bytes().to_vec())).collect()
    }

    fn words(c: &[Bytes]) -> Vec<String> {
        c.iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect()
    }

    fn proc(name: &str) -> Proc {
        PROCS.iter().copied().find(|p| p.name == name).unwrap()
    }

    #[test]
    fn calls_parse() {
        let c = parse_call("CALL sprig.kv_set('redis.db0', CONCAT('a', ','), x'00ff')").unwrap();
        assert_eq!(c.proc_name, "kv_set");
        assert_eq!(c.args, vec!["'redis.db0'", "CONCAT('a', ',')", "x'00ff'"]);
        let c = parse_call(" call `sprig`.`KV_HSET` ('t', ?, ?, ?) ; ").unwrap();
        assert_eq!(c.proc_name, "kv_hset");
        assert_eq!(c.args.len(), 4);
        assert_eq!(parse_call("CALL sprig.kv_nope('t', 'k')"), None);
        assert_eq!(parse_call("CALL sprig.mq_get('q')"), None);
        assert_eq!(parse_call("CALL sprigx.kv_set('t', 'k', 'v')"), None);
        assert_eq!(parse_call("CALL sprig.kv_set('t', 'k', 'v'"), None);
        assert_eq!(parse_call("CALL sprig.kv_set('t', , 'v')"), None);
        assert_eq!(
            parse_call("CALL sprig.kv_set('it''s', 'a\\'b', `c,d`)")
                .unwrap()
                .args
                .len(),
            3
        );
    }

    #[test]
    fn procedures_stand_for_redis_commands() {
        let c = |n: &str, v: &[Option<&str>]| command(proc(n), &vals(v)).map(|c| words(&c));
        assert_eq!(
            c("kv_set", &[Some("k"), Some("v")]).unwrap(),
            ["SET", "k", "v"]
        );
        assert_eq!(
            c("kv_set", &[Some("k"), Some("v"), Some("1500"), Some("Nx")]).unwrap(),
            ["SET", "k", "v", "PX", "1500", "NX"]
        );
        assert_eq!(
            c("kv_set", &[Some("k"), Some("v"), None, Some("xx")]).unwrap(),
            ["SET", "k", "v", "XX"]
        );
        assert!(c("kv_set", &[Some("k"), Some("v"), None, Some("gt")]).is_err());
        assert!(c("kv_set", &[Some("k"), None]).is_err());
        assert!(c("kv_set", &[None, Some("v")]).is_err());
        assert_eq!(c("kv_incr", &[Some("n")]).unwrap(), ["INCRBY", "n", "1"]);
        assert_eq!(
            c("kv_incr", &[Some("n"), Some("-4")]).unwrap(),
            ["INCRBY", "n", "-4"]
        );
        assert_eq!(
            c("kv_expire", &[Some("k"), Some("100"), Some("gt")]).unwrap(),
            ["PEXPIRE", "k", "100", "GT"]
        );
        assert_eq!(
            c(
                "kv_hset",
                &[Some("h"), Some("f"), Some("v"), Some("g"), Some("w")]
            )
            .unwrap(),
            ["HSET", "h", "f", "v", "g", "w"]
        );
        assert!(c("kv_hset", &[Some("h"), Some("f"), Some("v"), Some("g")]).is_err());
        assert_eq!(
            c("kv_zadd", &[Some("z"), Some("1.5"), Some("m")]).unwrap(),
            ["ZADD", "z", "1.5", "m"]
        );
        assert_eq!(
            c("kv_zincr", &[Some("z"), Some("2"), Some("m")]).unwrap(),
            ["ZINCRBY", "z", "2", "m"]
        );
        assert_eq!(c("kv_lpop", &[Some("l")]).unwrap(), ["LPOP", "l"]);
        assert_eq!(
            c("kv_rpop", &[Some("l"), Some("3")]).unwrap(),
            ["RPOP", "l", "3"]
        );
        assert_eq!(
            c("kv_del", &[Some("a"), Some("b")]).unwrap(),
            ["DEL", "a", "b"]
        );
        assert!(c("kv_del", &[Some("a"), None]).is_err());
        assert!(c("kv_persist", &[Some("a"), Some("b")]).is_err());
    }

    #[test]
    fn replies_become_rows_and_errors() {
        assert_eq!(rows(Frame::Integer(3)).unwrap(), vec![Some(b"3".to_vec())]);
        assert_eq!(
            rows(Frame::Null(sprig_proto_redis::NullShape::Bulk)).unwrap(),
            vec![None]
        );
        assert_eq!(
            rows(Frame::Array(vec![
                Frame::Bulk(Bytes::from("a")),
                Frame::Bulk(Bytes::from("b"))
            ]))
            .unwrap()
            .len(),
            2
        );
        let e = |t: &str| rows(Frame::error(t.to_owned())).unwrap_err();
        assert_eq!(
            e("WRONGTYPE Operation against a key holding the wrong kind of value").code(),
            Some(SprigCode::KvWrongType)
        );
        assert_eq!(
            e("ERR value is not an integer or out of range").code(),
            Some(SprigCode::KvValueInvalid)
        );
        assert_eq!(e("TRYAGAIN busy").code(), Some(SprigCode::ShardBusy));
        let r = e(&format!(
            "SPRIG {} {} a key a policy hides",
            SprigCode::KvWrongType.short_name(),
            SprigCode::KvWrongType.number()
        ));
        assert_eq!(r.code(), Some(SprigCode::KvWrongType));
        assert_eq!(r.message, "a key a policy hides");
    }
}
