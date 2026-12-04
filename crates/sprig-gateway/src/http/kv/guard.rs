//! Row-level security per key on a `KeyValue` namespace stored on the
//! engine (P8 slice 3). Policies go on the namespace's key table (`CREATE
//! POLICY ... ON db.<ns>`, its catalog object: `engine::kvcat`); when they
//! bind the caller, every verb asks the caller's own SQL session about the
//! keys it touches, so the planner's policy rewrite decides, exactly as
//! for `SELECT ... FROM db.<ns>`.
//!
//! ```text
//! a key is visible   it exists and SELECT FROM db.<ns> WHERE k IN (..)
//!                    returns it (the SELECT policies' USING)
//! Get, Scan          hidden keys read as absent (a Scan page skips them)
//! Delete, DEL,       a key deletes only when visible and the DELETE
//!   UNLINK, GETDEL   policies' USING passes; otherwise it reads as absent
//! Put, other writes  every key named: refused (39363) when it exists
//!                    hidden, fails UPDATE's USING, or its new row fails
//!                    UPDATE's (it exists) or INSERT's (it doesn't) WITH
//!                    CHECK; the new row is (k, type, v, expires_at), with
//!                    Put's type and value, else NULLs
//! Exec reads         hidden keys are passed to the command as a key that
//!                    never exists: nil, empty, 0
//! KEYS, SCAN         the reply's hidden keys left out
//! DBSIZE             SELECT COUNT(*) FROM db.<ns>
//! FT.SEARCH, FT.AGGREGATE, run inside the engine's search scope
//!   FT.TAGVALS, FT.INFO,   (sprig_redis_engine::with_scope): a document is
//!   FT._LIST, FT.EXPLAIN,  a hash the key filter shows (its key, type
//!   FT.CURSOR              'hash' and expiry as the row); counts and
//!                          statistics from those alone, FT.INFO without
//!                          counts, 39827 past search.max_window (SE1784);
//!                          without a compiled key filter: 39366
//! scripts, SORT BY/GET, RANDOMKEY, FLUSHDB, FLUSHALL, pub/sub, and any
//!   command whose keys the guard can't tell: refused (39366)
//! ```
//!
//! A write command needs write access to every key it names, sources of
//! `*STORE` commands included. The checks and the command are separate
//! steps: a concurrent change of a key between them (by a session the
//! policy lets write it) is not re-checked.
//!
//! The Redis front end guards Redis databases (`redis.db<n>`) with the same
//! checks, from the connection's session (`redis::rls`, SE1191).
//!
//! **The key filter (SE1430).** With `rls.key_filter` on (the default),
//! each check is answered by the session's policies compiled into a
//! [`KeyFilter`] when they compile: in memory for a policy on `k` alone,
//! with one batch read of the keys' metadata for one on `type`,
//! `expires_at` or `v`. Its answers are the statements' (the same texts,
//! resolver, evaluator and row); a policy it can't compile, and a check it
//! can't evaluate, take the statements above.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use sprig_auth::authz::rls::{RlsState, cmd};
use sprig_catalog::TenantCatalog;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_kv::SqlRunner as _;
use sprig_kv::layout::Namespace;
use sprig_kv::sql::{cell_i64, ident, lit};
use sprig_proto_redis::Frame;
use sprig_sql::rls::Cmd;

use super::super::sql::{Caller, SqlEngine};
use super::keyfilter::{self, KeyFilter};
use crate::engine::kvcat;
use crate::redis::SqlSession;

/// The qualifier of the namespace's columns in the guard's statements.
const Q: &str = "`__sprig_kq`";

/// Keys per statement.
const CHUNK: usize = 500;

/// Scan pages read at most to fill one filtered page.
const SCAN_PAGES: usize = 20;

/// The key a hidden key is passed to a command as: never present, since a
/// client naming it is refused under a policy.
pub(crate) const HIDDEN: &[u8] = b"\x00sprig:rls:hidden\x00";

fn unsupported(what: &str) -> SprigError {
    sprig_sql::rls::unsupported(what)
}

fn refused(ns: &Namespace, why: &str) -> SprigError {
    SprigError::new(
        SprigCode::RlsCheckFailed,
        format!(
            "new row violates row-level security policy for table `{}`.`{}` ({why})",
            ns.database, ns.table
        ),
    )
}

/// Key `k` as a literal the planner reads as a point on `k` (SE1192: a bare
/// `X'...'` isn't one, so `k IN (X'...')` read every key of the table).
fn key_lit(k: &[u8]) -> String {
    format!("_binary {}", lit(k))
}

fn sql_err(e: &sprig_kv::SqlError) -> SprigError {
    SprigError::standard(e.errno.unwrap_or(1105), *b"HY000", &e.message)
}

/// What a command does with keys, as the guard sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Shape {
    /// No key.
    Keyless,
    /// `KEYS`: the reply's keys filtered.
    ListKeys,
    /// `SCAN`: the reply's keys filtered.
    ScanKeys,
    /// `DBSIZE`: counted through SQL.
    DbSize,
    /// The keys at these argument positions.
    Keys {
        /// Positions.
        at: Vec<usize>,
        /// The command may write.
        write: bool,
        /// It only deletes (and reads) them.
        delete: bool,
    },
    /// A search command (`FT.*` that reads): runs inside the engine's
    /// search scope.
    Search,
    /// Refused under a policy.
    Refused(&'static str),
}

fn upper(b: &[u8]) -> String {
    String::from_utf8_lossy(b).to_ascii_uppercase()
}

/// `numkeys key...` at `args[at]`: the keys' positions.
fn numkeys(args: &[Bytes], at: usize) -> Option<Vec<usize>> {
    let n: usize = std::str::from_utf8(args.get(at)?).ok()?.parse().ok()?;
    let end = at + 1 + n;
    (end <= args.len()).then(|| (at + 1..end).collect())
}

/// What command `args` (name first) does with keys.
#[must_use]
pub(crate) fn shape(args: &[Bytes]) -> Shape {
    let Some(first) = args.first() else {
        return Shape::Keyless;
    };
    let name = String::from_utf8_lossy(first).to_ascii_lowercase();
    let Some(spec) = sprig_redis::engine::lookup(&name) else {
        return Shape::Refused("an unknown command");
    };
    let write = spec.has('w');
    let keys = |at: Vec<usize>| Shape::Keys {
        at,
        write,
        delete: matches!(name.as_str(), "del" | "unlink" | "getdel"),
    };
    let movable = |at: Option<Vec<usize>>| at.map_or(Shape::Refused("a malformed command"), keys);
    match name.as_str() {
        "ping" | "echo" | "time" | "select" | "command" | "lastsave" | "wait" | "waitaof" => {
            Shape::Keyless
        }
        "keys" => Shape::ListKeys,
        "ft.search" | "ft.aggregate" | "ft.tagvals" | "ft.info" | "ft._list" | "ft.explain"
        | "ft.explaincli" | "ft.cursor" => Shape::Search,
        "scan" => Shape::ScanKeys,
        "dbsize" => Shape::DbSize,
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro" | "script"
        | "function" => Shape::Refused("a script"),
        "randomkey" | "flushdb" | "flushall" | "swapdb" | "move" | "migrate" => {
            Shape::Refused("this command")
        }
        "sintercard" | "zunion" | "zinter" | "zdiff" | "zintercard" | "lmpop" | "zmpop" => {
            movable(numkeys(args, 1))
        }
        "blmpop" | "bzmpop" => movable(numkeys(args, 2)),
        "zunionstore" | "zinterstore" | "zdiffstore" => movable(numkeys(args, 2).map(|mut v| {
            v.insert(0, 1);
            v
        })),
        "sort" | "sort_ro" | "georadius" | "georadiusbymember" => {
            let mut at = vec![1];
            let mut i = 2;
            while i < args.len() {
                match upper(&args[i]).as_str() {
                    "BY" | "GET" if name.starts_with("sort") => {
                        return Shape::Refused("SORT with BY or GET");
                    }
                    "STORE" | "STOREDIST" if i + 1 < args.len() => {
                        at.push(i + 1);
                        i += 1;
                    }
                    _ => {}
                }
                i += 1;
            }
            (args.len() > 1).then_some(at).map_or(Shape::Keyless, keys)
        }
        "xread" | "xreadgroup" => {
            let at: Vec<usize> = args
                .iter()
                .position(|a| a.eq_ignore_ascii_case(b"STREAMS"))
                .map(|s| {
                    let rest = args.len() - s - 1;
                    (s + 1..s + 1 + rest / 2).collect()
                })
                .unwrap_or_default();
            if at.is_empty() {
                Shape::Refused("a malformed command")
            } else {
                keys(at)
            }
        }
        "xgroup" | "xinfo" => {
            if args.len() > 2 {
                keys(vec![2])
            } else {
                Shape::Keyless
            }
        }
        _ if spec.first > 0 => keys(spec.key_indexes(args.len())),
        _ => Shape::Refused("this command"),
    }
}

/// What the guard does with a command's reply.
#[derive(Debug)]
pub(crate) enum After {
    /// Nothing.
    Nothing,
    /// `KEYS`: hidden keys left out.
    Keys,
    /// `SCAN`: hidden keys left out of the page.
    Scan,
    /// Answered without running the command.
    Answer(Frame),
    /// Runs inside this search scope (`FT.*`).
    Search(sprig_redis_engine::db::SearchScope),
}

/// The guard of one call (see the module docs).
pub(crate) struct Guard {
    sql: SqlSession,
    ns: Namespace,
    table: String,
    /// The session's policies on `ns` compiled, when they compile and the
    /// filter is on.
    filter: Option<Arc<KeyFilter>>,
    /// Whether a check since it was last cleared read the database (an
    /// engine read or a statement): a pipeline's checks that read nothing
    /// can all run before its commands.
    pub(crate) read: bool,
}

/// What building the key filter found.
pub(crate) enum Built {
    /// No policy binds the session.
    Unbound,
    /// The policies, compiled.
    Filter(Arc<KeyFilter>),
    /// They don't compile, or the executor can't tell: the statements.
    Sql,
}

/// A namespace's or Redis database's keys on the engine.
pub(crate) type NsDb =
    Arc<sprig_redis_engine::EngineDb<sprig_redis_engine::Walled<sprig_redis_engine::EngineUnit>>>;

impl Guard {
    /// The guard of namespace `ns` (object `object`) for `caller`, when
    /// row-level security policies on it bind the caller.
    ///
    /// # Errors
    /// The policy's (39364); 39366 when the executor can't tell.
    pub(super) async fn of(
        engine: &Arc<SqlEngine>,
        caller: &Caller,
        cat: &TenantCatalog,
        ns: &Namespace,
        object: u32,
    ) -> Result<Option<Self>> {
        let Some(id) = kvcat::object_id(object, 0) else {
            return Ok(None);
        };
        // No catalog object (made before 2b, untouched since): no policy
        // can name it yet.
        if !kvcat::has_objects(cat, object) {
            return Ok(None);
        }
        if !RlsState::of(cat)
            .and_then(|s| s.security(id))
            .is_some_and(|s| s.enabled)
        {
            return Ok(None);
        }
        let sql = SqlSession::open(
            &engine.sessions,
            &engine.executor,
            &caller.principal,
            caller.listener,
            caller.generation,
            caller.peer,
            caller.tls.clone(),
        )?;
        let mut g = Self::new(sql, ns);
        if engine
            .tenants
            .as_deref()
            .is_some_and(|svc| keyfilter::enabled(svc, cat))
        {
            match g.build_filter().await? {
                Built::Unbound => return Ok(None),
                Built::Filter(f) => {
                    g.filter = Some(f);
                    return Ok(Some(g));
                }
                Built::Sql => {}
            }
        }
        Ok(g.binds().await?.then_some(g))
    }

    /// The guard of `ns` in the session `sql` (its user's own), whether or
    /// not policies bind it ([`Guard::binds`]).
    pub(crate) fn new(sql: SqlSession, ns: &Namespace) -> Self {
        Self {
            sql,
            table: format!("{}.{}", ident(&ns.database), ident(&ns.table)),
            ns: ns.clone(),
            filter: None,
            read: false,
        }
    }

    /// Guards `ns` from now on (the same session); its key filter is set
    /// again ([`Guard::set_filter`]).
    pub(crate) fn target(&mut self, ns: &Namespace) {
        if self.ns.database != ns.database || self.ns.table != ns.table {
            self.table = format!("{}.{}", ident(&ns.database), ident(&ns.table));
            self.ns = ns.clone();
            self.filter = None;
        }
    }

    /// Checks with `filter` (the session's policies on the guarded table,
    /// compiled), or with statements (`None`).
    pub(crate) fn set_filter(&mut self, filter: Option<Arc<KeyFilter>>) {
        self.filter = filter;
    }

    /// The session's policies on the guarded table, compiled into a key
    /// filter when they compile (SE1430).
    ///
    /// # Errors
    /// The policy's (39364).
    pub(crate) async fn build_filter(&mut self) -> Result<Built> {
        let texts = match self
            .sql
            .row_policy_texts(&self.ns.database, &self.ns.table, keyfilter::QUAL)
            .await
        {
            None => return Ok(Built::Sql),
            Some(Err(e)) => return Err(e),
            Some(Ok(None)) => return Ok(Built::Unbound),
            Some(Ok(Some(t))) => t,
        };
        Ok(match KeyFilter::compile(&texts) {
            Ok(f) => Built::Filter(Arc::new(f)),
            Err(why) => {
                tracing::debug!(database = %self.ns.database, table = %self.ns.table, why = %why.0,
                    "row-level security not compiled into a key filter; checks run as statements");
                Built::Sql
            }
        })
    }

    /// Whether row-level security policies on the key table bind the
    /// session's user now (its `SELECT` policies; an owner or `BYPASS RLS`
    /// user isn't bound unless the security is forced).
    ///
    /// # Errors
    /// The policy's (39364); 39366 when the executor can't tell.
    pub(crate) async fn binds(&mut self) -> Result<bool> {
        match self
            .sql
            .row_policy_predicate(&self.ns.database, &self.ns.table, Q, &[Cmd::Select], None)
            .await
        {
            None => Err(unsupported(
                "a key-value call whose row-level security this gateway can't tell",
            )),
            Some(Err(e)) => Err(e),
            Some(Ok(p)) => Ok(p.is_some()),
        }
    }

    async fn rows(&mut self, text: &str) -> Result<Vec<sprig_kv::sql::Row>> {
        self.read = true;
        if self.filter.is_none() {
            keyfilter::count_fallback();
        }
        self.sql.query(text).await.map_err(|e| sql_err(&e))
    }

    /// The condition `using` (or `WITH CHECK` of `check`) on the
    /// namespace's rows, its columns qualified with [`Q`]; `TRUE` when no
    /// policy binds the session now.
    async fn predicate(&mut self, using: &[Cmd], check: Option<u8>) -> Result<String> {
        match self
            .sql
            .row_policy_predicate(&self.ns.database, &self.ns.table, Q, using, check)
            .await
        {
            Some(Ok(Some(p))) => Ok(p),
            Some(Ok(None)) => Ok("TRUE".to_owned()),
            Some(Err(e)) => Err(e),
            None => Err(unsupported(
                "a key-value call whose row-level security this gateway can't tell",
            )),
        }
    }

    /// The keys of `keys` the statement `SELECT k FROM db.<ns> AS q WHERE
    /// q.k IN (...) AND (cond)` returns, the session's `SELECT` policies
    /// applied by the rewrite.
    async fn select(&mut self, keys: &[Vec<u8>], cond: Option<&str>) -> Result<HashSet<Vec<u8>>> {
        let mut out = HashSet::new();
        let mut uniq: Vec<&Vec<u8>> = keys.iter().collect();
        uniq.sort_unstable();
        uniq.dedup();
        for chunk in uniq.chunks(CHUNK) {
            let list = chunk
                .iter()
                .map(|k| key_lit(k))
                .collect::<Vec<_>>()
                .join(", ");
            let extra = cond.map(|c| format!(" AND ({c})")).unwrap_or_default();
            let text = format!(
                "SELECT {Q}.`k` FROM {} AS {Q} WHERE {Q}.`k` IN ({list}){extra}",
                self.table
            );
            for r in self.rows(&text).await? {
                if let Some(k) = r.into_iter().next().flatten() {
                    out.insert(k);
                }
            }
        }
        Ok(out)
    }

    /// The keys of `keys` that exist and the session may see. Under a
    /// key filter of `k` alone, the keys it may see if they exist (a
    /// missing key reads as missing either way).
    ///
    /// # Errors
    /// The statement's; the engine's.
    pub(crate) async fn visible(
        &mut self,
        db: &NsDb,
        keys: &[Vec<u8>],
    ) -> Result<HashSet<Vec<u8>>> {
        if let Some(f) = self.filter.clone()
            && let Some(r) = f.visible(db, keys).await
        {
            let (v, read) = r?;
            self.read |= read;
            return Ok(v);
        }
        self.select(keys, None).await
    }

    /// The keys of `keys` the session may delete: visible, and the
    /// `DELETE` policies' `USING` passes; others read as absent (as for
    /// [`Guard::visible`] under a key filter of `k` alone).
    ///
    /// # Errors
    /// The statement's; the policy's; the engine's.
    pub(crate) async fn deletable(
        &mut self,
        db: &NsDb,
        keys: &[Vec<u8>],
    ) -> Result<HashSet<Vec<u8>>> {
        if let Some(f) = self.filter.clone()
            && let Some(r) = f.deletable(db, keys).await
        {
            let (v, read) = r?;
            self.read |= read;
            return Ok(v);
        }
        let p = self.predicate(&[Cmd::Delete], None).await?;
        self.select(keys, Some(&p)).await
    }

    /// The keys of `rows` whose new rows `(k, type, v)` pass the `WITH
    /// CHECK` condition of command `bit`.
    async fn checked(
        &mut self,
        rows: &[(Vec<u8>, Option<&[u8]>)],
        bit: u8,
    ) -> Result<HashSet<Vec<u8>>> {
        let p = self.predicate(&[], Some(bit)).await?;
        let mut out = HashSet::new();
        for chunk in rows.chunks(CHUNK) {
            let derived = chunk
                .iter()
                .map(|(k, v)| {
                    let (ty, val) = match v {
                        Some(v) => ("'string'".to_owned(), lit(v)),
                        None => ("CAST(NULL AS CHAR)".to_owned(), "CAST(NULL AS BINARY)".to_owned()),
                    };
                    format!(
                        "SELECT {} AS `k`, {ty} AS `type`, {val} AS `v`, CAST(NULL AS DATETIME(3)) AS `expires_at`",
                        lit(k)
                    )
                })
                .collect::<Vec<_>>()
                .join(" UNION ALL ");
            let text = format!("SELECT {Q}.`k` FROM ({derived}) AS {Q} WHERE {p}");
            for r in self.rows(&text).await? {
                if let Some(k) = r.into_iter().next().flatten() {
                    out.insert(k);
                }
            }
        }
        Ok(out)
    }

    /// Checks a write of every key of `keys` (`value`: `Put`'s new string):
    /// 39363 unless the session may write each (see the module docs).
    ///
    /// # Errors
    /// 39363; the statements'; the engine's.
    pub(crate) async fn check_write(
        &mut self,
        db: &NsDb,
        keys: &[Vec<u8>],
        value: Option<&[u8]>,
    ) -> Result<()> {
        self.check_write_in(db, keys, value, &HashSet::new()).await
    }

    /// [`Guard::check_write`], with `written`: keys an earlier command of
    /// the same transaction passed this check for (checked already).
    async fn check_write_in(
        &mut self,
        db: &NsDb,
        keys: &[Vec<u8>],
        value: Option<&[u8]>,
        written: &HashSet<Vec<u8>>,
    ) -> Result<()> {
        if keys.iter().any(|k| k.as_slice() == HIDDEN) {
            return Err(refused(&self.ns, "a reserved key"));
        }
        let mut uniq: Vec<Vec<u8>> = keys
            .iter()
            .filter(|k| !written.contains(*k))
            .cloned()
            .collect();
        uniq.sort_unstable();
        uniq.dedup();
        if let Some(f) = self.filter.clone()
            && let Some(r) = f.write(db, &uniq, value).await
        {
            let (answer, read) = r?;
            self.read |= read;
            return answer.map_err(|why| refused(&self.ns, why));
        }
        self.read = true;
        let mut exists = Vec::new();
        let mut new = Vec::new();
        for k in uniq {
            // `kv_get` reads strings; another type answers WRONGTYPE, so
            // the key exists.
            match db.kv_get(&k).await {
                Ok(Some(_)) => exists.push(k),
                Ok(None) => new.push(k),
                Err(e) if e.code() == Some(SprigCode::KvWrongType) => exists.push(k),
                Err(e) => return Err(e),
            }
        }
        if !exists.is_empty() {
            let p = self.predicate(&[Cmd::Update], None).await?;
            let ok = self.select(&exists, Some(&p)).await?;
            if exists.iter().any(|k| !ok.contains(k)) {
                return Err(refused(&self.ns, "a key the session may not change"));
            }
            let rows: Vec<(Vec<u8>, Option<&[u8]>)> =
                exists.iter().map(|k| (k.clone(), value)).collect();
            let ok = self.checked(&rows, cmd::UPDATE).await?;
            if exists.iter().any(|k| !ok.contains(k)) {
                return Err(refused(&self.ns, "the changed key fails WITH CHECK"));
            }
        }
        if !new.is_empty() {
            let rows: Vec<(Vec<u8>, Option<&[u8]>)> =
                new.iter().map(|k| (k.clone(), value)).collect();
            let ok = self.checked(&rows, cmd::INSERT).await?;
            if new.iter().any(|k| !ok.contains(k)) {
                return Err(refused(&self.ns, "a new key fails WITH CHECK"));
            }
        }
        Ok(())
    }

    /// The command `args` as it runs for the session, and what to do with
    /// its reply (see the module docs).
    ///
    /// # Errors
    /// 39363, 39366; the statements'.
    pub(super) async fn exec(
        &mut self,
        db: &NsDb,
        args: Vec<Bytes>,
    ) -> Result<(Vec<Bytes>, After)> {
        let (args, after) = self.exec_in(db, args, &mut HashSet::new()).await?;
        // The API's namespaces have no search indexes on the engine.
        if matches!(after, After::Search(_)) {
            return Err(unsupported(
                "FT.* on a key-value namespace with row-level security",
            ));
        }
        Ok((args, after))
    }

    /// The engine's search scope for this session (SE1784): a document is
    /// visible when the key filter shows its row (key, `'hash'`, no value,
    /// its expiry); the window is `search.max_window`.
    ///
    /// # Errors
    /// 39366 without a compiled key filter: the statements' path can't
    /// answer per document inside the engine's scan.
    fn search_scope(&self) -> Result<sprig_redis_engine::db::SearchScope> {
        use super::keyfilter::{RowMap, Step};
        let Some(f) = self.filter.clone() else {
            return Err(unsupported(
                "FT.* where the key filter can't evaluate the row-level security policies \
                 (rls.key_filter off, or a policy it doesn't compile)",
            ));
        };
        let visible: sprig_redis_engine::db::DocVisible = Arc::new(move |key, exp| {
            let k = key.to_vec();
            let row = crate::engine::general::storage::redis::key_row(key, "hash", None, exp);
            let map: RowMap = std::iter::once((k.clone(), row)).collect();
            match f.visible_rows(std::slice::from_ref(&k), Some(&map)) {
                Some(Step::Done(set)) => Some(set.contains(&k)),
                _ => None,
            }
        });
        let window = crate::search::service().map(|s| s.knobs().max_window);
        let too_many = crate::redis::search::error_frame(&crate::search::visible::too_many(
            window.unwrap_or_default(),
        ));
        Ok(sprig_redis_engine::db::SearchScope {
            visible,
            window,
            too_many,
        })
    }

    /// [`Guard::exec`] of one command of a transaction (Redis's `EXEC`):
    /// `written` holds the keys earlier commands of it passed the write
    /// check for. They count as visible, deletable and writable here, since
    /// the transaction may have made them; a write adds its keys.
    ///
    /// # Errors
    /// 39363, 39366; the statements'.
    pub(crate) async fn exec_in(
        &mut self,
        db: &NsDb,
        mut args: Vec<Bytes>,
        written: &mut HashSet<Vec<u8>>,
    ) -> Result<(Vec<Bytes>, After)> {
        if args.iter().skip(1).any(|a| a.as_ref() == HIDDEN) {
            return Err(refused(&self.ns, "a reserved key"));
        }
        match shape(&args) {
            Shape::Keyless => Ok((args, After::Nothing)),
            Shape::ListKeys => {
                self.reads_after();
                Ok((args, After::Keys))
            }
            Shape::ScanKeys => {
                self.reads_after();
                Ok((args, After::Scan))
            }
            Shape::DbSize => {
                let text = format!("SELECT COUNT(*) FROM {}", self.table);
                let n = self
                    .rows(&text)
                    .await?
                    .first()
                    .map_or(0, |r| cell_i64(r.first().and_then(Option::as_ref)));
                Ok((args, After::Answer(Frame::Integer(n))))
            }
            Shape::Search => self.search_scope().map(|sc| (args, After::Search(sc))),
            Shape::Refused(why) => Err(unsupported(&format!(
                "{why} on a key-value namespace with row-level security"
            ))),
            Shape::Keys { at, write, delete } => {
                let keys: Vec<Vec<u8>> = at
                    .iter()
                    .filter_map(|i| args.get(*i))
                    .map(|k| k.to_vec())
                    .collect();
                if write && !delete {
                    self.check_write_in(db, &keys, None, written).await?;
                    written.extend(keys);
                    return Ok((args, After::Nothing));
                }
                let mut ok = if delete {
                    self.deletable(db, &keys).await?
                } else {
                    self.visible(db, &keys).await?
                };
                ok.extend(keys.iter().filter(|k| written.contains(*k)).cloned());
                for i in at {
                    if args.get(i).is_some_and(|k| !ok.contains(&k[..])) {
                        args[i] = Bytes::from_static(HIDDEN);
                    }
                }
                Ok((args, After::Nothing))
            }
        }
    }

    /// Notes a reply whose keys are checked after its command: a check
    /// that reads the database then reads after any command run with it.
    fn reads_after(&mut self) {
        self.read |= self
            .filter
            .as_ref()
            .is_none_or(|f| f.select_class() != keyfilter::Class::K);
    }

    /// `frames` (a command's reply) with what `after` asks done.
    ///
    /// # Errors
    /// The statements'.
    pub(crate) async fn after(
        &mut self,
        db: &NsDb,
        after: After,
        frames: Vec<Frame>,
    ) -> Result<Vec<Frame>> {
        self.after_in(db, after, frames, &HashSet::new()).await
    }

    /// [`Guard::after`] in a transaction: keys of `written` (see
    /// [`Guard::exec_in`]) count as visible.
    ///
    /// # Errors
    /// The statements'.
    pub(crate) async fn after_in(
        &mut self,
        db: &NsDb,
        after: After,
        mut frames: Vec<Frame>,
        written: &HashSet<Vec<u8>>,
    ) -> Result<Vec<Frame>> {
        let list = match (&after, frames.first_mut()) {
            (After::Keys, Some(Frame::Array(v) | Frame::Set(v))) => Some(v),
            (After::Scan, Some(Frame::Array(v))) if v.len() == 2 => match &mut v[1] {
                Frame::Array(k) | Frame::Set(k) => Some(k),
                _ => None,
            },
            _ => None,
        };
        let Some(list) = list else {
            return Ok(match after {
                After::Answer(f) => vec![f],
                _ => frames,
            });
        };
        let keys: Vec<Vec<u8>> = list
            .iter()
            .filter_map(|f| match f {
                Frame::Bulk(b) | Frame::Simple(b) => Some(b.to_vec()),
                _ => None,
            })
            .collect();
        let taken = std::mem::take(list);
        let vis = self.visible(db, &keys).await?;
        let kept = taken
            .into_iter()
            .filter(|f| match f {
                Frame::Bulk(b) | Frame::Simple(b) => {
                    vis.contains(&b[..]) || written.contains(&b[..])
                }
                _ => false,
            })
            .collect();
        if let Some(l) = match (&after, frames.first_mut()) {
            (After::Keys, Some(Frame::Array(v) | Frame::Set(v))) => Some(v),
            (After::Scan, Some(Frame::Array(v))) if v.len() == 2 => match &mut v[1] {
                Frame::Array(k) | Frame::Set(k) => Some(k),
                _ => None,
            },
            _ => None,
        } {
            *l = kept;
        }
        Ok(frames)
    }

    /// A `Scan` page with the hidden keys left out: pages are read until
    /// `limit` visible entries or the end ([`SCAN_PAGES`] at most); the
    /// entries and the next page token.
    ///
    /// # Errors
    /// The engine's; the statements'.
    pub(crate) async fn scan(
        &mut self,
        db: &NsDb,
        prefix: &[u8],
        mut token: Vec<u8>,
        limit: usize,
    ) -> Result<(Vec<sprig_redis_engine::KvEntry>, Option<Vec<u8>>)> {
        let mut out = Vec::new();
        for _ in 0..SCAN_PAGES {
            let (entries, next) = db.kv_scan(prefix, &token, limit - out.len()).await?;
            let keys: Vec<Vec<u8>> = entries.iter().map(|e| e.key.to_vec()).collect();
            let vis = self.visible(db, &keys).await?;
            out.extend(entries.into_iter().filter(|e| vis.contains(&e.key[..])));
            match next {
                Some(n) if out.len() < limit => token = n.to_vec(),
                other => return Ok((out, other.map(|n| n.to_vec()))),
            }
        }
        Ok((out, Some(token)))
    }
}

impl Guard {
    /// Whether a notification naming `key` (a keyspace notification) may
    /// reach the session: the row `(k, NULL, NULL, NULL)` passes its
    /// `SELECT` policies (so a deleted key's own notification reaches it
    /// under a policy on `k`), or the key exists and is visible.
    ///
    /// # Errors
    /// The statements'; the policy's.
    pub(crate) async fn notify(&mut self, db: &NsDb, key: &[u8]) -> Result<bool> {
        if key == HIDDEN {
            return Ok(false);
        }
        if let Some(f) = self.filter.clone()
            && let Some(r) = f.notify(db, key).await
        {
            return r.map(|(seen, _)| seen);
        }
        let p = self.predicate(&[Cmd::Select], None).await?;
        let text = format!(
            "SELECT {Q}.`k` FROM (SELECT {} AS `k`, CAST(NULL AS CHAR) AS `type`, CAST(NULL AS BINARY) AS `v`, CAST(NULL AS DATETIME(3)) AS `expires_at`) AS {Q} WHERE {p}",
            lit(key)
        );
        if !self.rows(&text).await?.is_empty() {
            return Ok(true);
        }
        Ok(!self.select(&[key.to_vec()], None).await?.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(v: &[&str]) -> Vec<Bytes> {
        v.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    fn at(s: Shape) -> (Vec<usize>, bool, bool) {
        match s {
            Shape::Keys { at, write, delete } => (at, write, delete),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn keys_are_binary_literals() {
        assert_eq!(key_lit(b"ab"), "_binary X'6162'");
        assert_eq!(key_lit(b""), "_binary ''");
    }

    #[test]
    fn shapes_name_every_key() {
        assert_eq!(at(shape(&a(&["GET", "k"]))), (vec![1], false, false));
        assert_eq!(
            at(shape(&a(&["mget", "a", "b"]))),
            (vec![1, 2], false, false)
        );
        assert_eq!(
            at(shape(&a(&["MSET", "a", "1", "b", "2"]))),
            (vec![1, 3], true, false)
        );
        assert_eq!(at(shape(&a(&["DEL", "a", "b"]))), (vec![1, 2], true, true));
        assert_eq!(at(shape(&a(&["getdel", "a"]))), (vec![1], true, true));
        assert_eq!(
            at(shape(&a(&[
                "ZUNIONSTORE",
                "d",
                "2",
                "a",
                "b",
                "WEIGHTS",
                "1",
                "2"
            ]))),
            (vec![1, 3, 4], true, false)
        );
        assert_eq!(at(shape(&a(&["ZUNION", "2", "a", "b"]))).0, vec![2, 3]);
        assert_eq!(
            at(shape(&a(&["BLMPOP", "0", "2", "a", "b", "LEFT"]))).0,
            vec![3, 4]
        );
        assert_eq!(
            at(shape(&a(&["SORT", "a", "STORE", "d"]))),
            (vec![1, 3], true, false)
        );
        assert_eq!(
            shape(&a(&["SORT", "a", "BY", "w_*"])),
            Shape::Refused("SORT with BY or GET")
        );
        assert_eq!(
            at(shape(&a(&[
                "XREAD", "COUNT", "2", "STREAMS", "s1", "s2", "0", "0"
            ])))
            .0,
            vec![4, 5]
        );
        assert_eq!(at(shape(&a(&["BLPOP", "a", "b", "0"]))).0, vec![1, 2]);
        assert_eq!(
            at(shape(&a(&["BITOP", "AND", "d", "a", "b"]))).0,
            vec![2, 3, 4]
        );
        assert_eq!(at(shape(&a(&["OBJECT", "ENCODING", "a"]))).0, vec![2]);
        assert_eq!(
            at(shape(&a(&["COPY", "a", "b"]))),
            (vec![1, 2], true, false)
        );
        assert_eq!(shape(&a(&["KEYS", "*"])), Shape::ListKeys);
        assert_eq!(shape(&a(&["SCAN", "0"])), Shape::ScanKeys);
        assert_eq!(shape(&a(&["DBSIZE"])), Shape::DbSize);
        assert_eq!(shape(&a(&["PING"])), Shape::Keyless);
        for refused in [
            &["EVAL", "return 1", "0"][..],
            &["RANDOMKEY"],
            &["FLUSHDB"],
            &["MEMORY", "USAGE", "a"],
            &["NOSUCH", "a"],
            &["ZUNION", "9", "a"],
            &["PUBLISH", "c", "m"],
        ] {
            assert!(
                matches!(shape(&a(refused)), Shape::Refused(_)),
                "{refused:?}: {:?}",
                shape(&a(refused))
            );
        }
    }
}
