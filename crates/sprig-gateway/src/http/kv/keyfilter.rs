//! Row-level security on a key table as an in-memory key filter (SE1430,
//! SE958's option B): the session's policies on a Redis database's
//! `db<n>` or a `KeyValue` namespace's `<ns>`, compiled once and evaluated
//! per key, instead of an SQL statement per check (`guard`).
//!
//! ```text
//! the texts      the five conditions the SQL path uses (SELECT, UPDATE and
//!                DELETE USING, UPDATE and INSERT WITH CHECK), rendered by the
//!                session's own resolver with its values bound as literals
//!                (SessionExec::row_policy_texts)
//! compiled by    the planner's scalar resolver against the key table's
//!                definition, then the expression engine, in the session's
//!                persona and sql_mode: SQL's own evaluator
//! evaluated on   the row SELECT * FROM the key table gives (`key_row`, the
//!                same function), or the new row the write check builds
//! class K        reads only k: no engine read at all
//! class M, V     reads type / expires_at (M) or v too (V): one batch read of
//!                the keys' metadata (EngineDb::key_rows)
//! not compiled   a subquery (an ACL-table policy), a subtree above
//!                rls.inline_subtree_max, a function that reads the session or
//!                the clock, anything the resolver or the engine refuses: the
//!                database stays on the SQL path for that session
//! fails at run   an evaluation error: that check goes to the SQL path
//! ```
//!
//! The filter never answers "allowed" on a failure: anything it can't
//! decide is decided by the SQL path. `rls.key_filter` off sends every
//! check there.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_catalog::TenantCatalog;
use sprig_common::Result;
use sprig_exec::{Compiled, Ctx, Session};
use sqlparser::ast;

use crate::engine::general::storage::redis::key_row;
use crate::http::kv::guard::NsDb;
use crate::tenant::rls::PolicyTexts;

type Value = sprig_engine::row::Value;

/// The name the key table goes by in the texts (`` `__sprig_kq`.`k` ``).
pub(crate) const QUAL: &str = "`__sprig_kq`";
const TABLE: &str = "__sprig_kq";

/// How long a filter that bound subtree values lasts (the subtree cache's
/// own life, `tenant::rls::subtree`).
const TREE_LIFE: Duration = Duration::from_secs(5);

/// What a condition reads of the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Class {
    /// Nothing, or only `k`: no engine read.
    K,
    /// `type` or `expires_at`: the key's metadata.
    M,
    /// `v`: the metadata and a string's whole value.
    V,
}

/// One condition, compiled.
#[derive(Clone)]
enum Clause {
    /// Reads nothing: always this.
    Const(bool),
    /// Evaluated per row.
    Expr(Box<Compiled>, Class),
}

impl Clause {
    fn class(&self) -> Class {
        match self {
            Clause::Const(_) => Class::K,
            Clause::Expr(_, c) => *c,
        }
    }
}

/// Functions the filter doesn't evaluate: they read the session, the
/// clock or chance, which the SQL path's statement fills in.
const SESSION_FUNCTIONS: &[&str] = &[
    "BENCHMARK",
    "CONNECTION_ID",
    "CURDATE",
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "CURTIME",
    "DATABASE",
    "DEFAULT",
    "FOUND_ROWS",
    "GET_LOCK",
    "IS_FREE_LOCK",
    "IS_USED_LOCK",
    "LASTVAL",
    "LAST_INSERT_ID",
    "LAST_VALUE",
    "LOAD_FILE",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "MASTER_POS_WAIT",
    "NEXTVAL",
    "NOW",
    "RAND",
    "RANDOM_BYTES",
    "RELEASE_ALL_LOCKS",
    "RELEASE_LOCK",
    "ROWNUM",
    "ROW_COUNT",
    "SCHEMA",
    "SESSION_USER",
    "SETVAL",
    "SLEEP",
    "SYSDATE",
    "SYSTEM_USER",
    "SYS_GUID",
    "UNIX_TIMESTAMP",
    "USER",
    "UTC_DATE",
    "UTC_TIME",
    "UTC_TIMESTAMP",
    "UUID",
    "UUID_SHORT",
    "UUID_V4",
    "UUID_V7",
    "VALUES",
    "VERSION",
];

/// Why a policy set stays on the SQL path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NotCompiled(pub String);

/// A session's row-level security on one key table, compiled (see the
/// module docs).
pub(crate) struct KeyFilter {
    session: Session,
    /// Over the stored row: SELECT, UPDATE and DELETE USING.
    select: Clause,
    update: Clause,
    delete: Clause,
    /// Over a built row: SELECT USING (a notification's row), UPDATE and
    /// INSERT WITH CHECK.
    select_new: Clause,
    update_check: Clause,
    insert_check: Clause,
    /// The catalog snapshot it was compiled at.
    pub(crate) version: u64,
    /// When it lapses (subtree values), if ever.
    until: Option<Instant>,
}

impl std::fmt::Debug for KeyFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyFilter")
            .field("version", &self.version)
            .field("select", &self.select.class())
            .finish_non_exhaustive()
    }
}

/// Whether the key filter is on for the tenant (`rls.key_filter`).
pub(crate) fn enabled(svc: &crate::tenant::TenantServices, cat: &TenantCatalog) -> bool {
    svc.settings.get(
        &sprig_auth::authz::settings::RLS_KEY_FILTER,
        &cat.setting_ctx(&svc.dc),
        Some(&cat.settings),
    )
}

/// Counts a check by how it was answered.
fn count(outcome: &'static str) {
    metrics::counter!("sprig_rls_key_filter_total", "outcome" => outcome).increment(1);
}

/// Counts a check the SQL path answered because the policies don't
/// compile.
pub(crate) fn count_fallback() {
    count("fallback");
}

/// The condition `text` as a parsed expression, the way the SQL path's
/// statement reads it.
fn parse(text: &str) -> std::result::Result<ast::Expr, NotCompiled> {
    let sql = format!("SELECT 1 FROM {QUAL} WHERE ({text})");
    let mut v = sqlparser::parser::Parser::parse_sql(&sprig_plan::dialect::SprigMySql, &sql)
        .map_err(|e| NotCompiled(format!("unparsed: {e}")))?;
    let (Some(ast::Statement::Query(q)), true) = (v.pop(), v.is_empty()) else {
        return Err(NotCompiled("not one statement".into()));
    };
    let ast::SetExpr::Select(s) = *q.body else {
        return Err(NotCompiled("not a SELECT".into()));
    };
    s.selection
        .clone()
        .ok_or_else(|| NotCompiled("no condition".into()))
}

/// Why `e` can't be evaluated outside its statement, if it can't.
fn session_bound(e: &ast::Expr) -> Option<String> {
    let mut why = None;
    let _ = ast::visit_expressions(e, |x: &ast::Expr| {
        let name = match x {
            ast::Expr::Function(f) => Some(f.name.to_string()),
            ast::Expr::Identifier(i) => Some(i.value.clone()),
            ast::Expr::CompoundIdentifier(p) => p.first().map(|i| i.value.clone()),
            _ => None,
        };
        if let Some(n) = name {
            let u = n.to_ascii_uppercase();
            let bare = u.rsplit('.').next().unwrap_or(&u).trim_matches('`');
            if n.starts_with('@') || SESSION_FUNCTIONS.contains(&bare) || bare.starts_with("SPRIG_")
            {
                why = Some(format!("it reads {n}"));
                return std::ops::ControlFlow::Break(());
            }
        }
        if matches!(
            x,
            ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. }
        ) {
            why = Some("a subquery".into());
            return std::ops::ControlFlow::Break(());
        }
        // The SQL path's range analysis on `k` reads `k = 'x' COLLATE c`
        // as the point 'x' (the bytes), where the condition itself also
        // matches other letter cases (SE1432): such a policy stays on SQL.
        if matches!(x, ast::Expr::Collate { .. }) {
            why = Some("an explicit COLLATE".into());
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    why
}

/// Compiles condition `text` over the key table's row.
fn compile_one(
    text: &str,
    def: &crate::engine::table::TableDef,
    session: &Session,
) -> std::result::Result<Clause, NotCompiled> {
    match text.trim() {
        "TRUE" => return Ok(Clause::Const(true)),
        "FALSE" => return Ok(Clause::Const(false)),
        _ => {}
    }
    let e = parse(text)?;
    if let Some(why) = session_bound(&e) {
        return Err(NotCompiled(why));
    }
    let table = crate::engine::general::names::plan_table(def, "");
    let db = sprig_plan::mem::MemDb::new("");
    let storage: Arc<dyn sprig_plan::access::Storage> = Arc::new(db.clone());
    let planner = sprig_plan::Planner::new(&db, storage, session);
    let (x, read) = planner
        .scalar(&table, &e)
        .map_err(|err| NotCompiled(err.message))?;
    let c = sprig_exec::compile(&x, session).map_err(|err| NotCompiled(err.message))?;
    let class = if read.contains(&2) {
        Class::V
    } else if read.iter().any(|c| *c != 0) {
        Class::M
    } else {
        Class::K
    };
    if read.is_empty() {
        let row = [Value::Null, Value::Null, Value::Null, Value::Null];
        let mut ctx = Ctx::new(session);
        return c
            .eval_bool(&mut ctx, &row)
            .map(Clause::Const)
            .map_err(|err| NotCompiled(err.message));
    }
    Ok(Clause::Expr(Box::new(c), class))
}

/// A key's row as a `K` condition reads it (only `k` set).
fn k_row(key: &[u8]) -> [Value; 4] {
    [
        Value::Bytes(Bytes::copy_from_slice(key)),
        Value::Null,
        Value::Null,
        Value::Null,
    ]
}

/// The new row a write check reads (`Guard::checked`): `(k, NULL, NULL,
/// NULL)` for a Redis command, `(k, 'string', value, NULL)` for `Put`.
fn new_row(key: &[u8], value: Option<&[u8]>) -> [Value; 4] {
    match value {
        Some(v) => [
            Value::Bytes(Bytes::copy_from_slice(key)),
            Value::Str(Bytes::from_static(b"string")),
            Value::Bytes(Bytes::copy_from_slice(v)),
            Value::Null,
        ],
        None => k_row(key),
    }
}

/// A key's stored row, as `SELECT * FROM` the key table gives it.
fn stored_row(key: &[u8], r: sprig_redis_engine::KeyRow) -> Vec<Value> {
    key_row(key, r.kind, r.value, r.expires_at_ms)
}

/// The stored rows of the keys a check read: a key that doesn't exist (or
/// has expired) has none.
pub(crate) type RowMap = HashMap<Vec<u8>, Vec<Value>>;

/// A check's progress.
pub(crate) enum Step<T> {
    /// Its answer.
    Done(T),
    /// It needs the keys' stored rows.
    Rows,
}

/// An answer, and whether finding it read the database; `None`: a
/// condition failed to evaluate (the SQL path answers).
pub(crate) type Checked<T> = Option<Result<(T, bool)>>;

impl KeyFilter {
    /// Compiles the session's conditions `t`.
    ///
    /// # Errors
    /// [`NotCompiled`]: one of them doesn't compile (the whole table stays
    /// on the SQL path for the session).
    pub(crate) fn compile(t: &PolicyTexts) -> std::result::Result<Self, NotCompiled> {
        if t.no_backslash_escapes {
            return Err(NotCompiled("NO_BACKSLASH_ESCAPES".into()));
        }
        // The guard's session is MariaDB's (`redis::PERSONA`); a hex
        // literal is a number in a MySQL session's numeric context, which
        // a column can't show.
        if !t.session.persona.is_maria() {
            return Err(NotCompiled("a MySQL session".into()));
        }
        let def = crate::engine::redistable::key_table_def(TABLE)
            .ok_or_else(|| NotCompiled("no key table definition".into()))?;
        // The row a check builds, typed as the guard's derived row: `type`
        // may be NULL, in the connection's collation (a literal's).
        let new =
            crate::engine::redistable::new_row_def(TABLE, t.session.collation_connection.name())
                .ok_or_else(|| NotCompiled("no new-row definition".into()))?;
        // As the planner's statements over a table (`Planner::plan`).
        let mut session = t.session.clone();
        session.fold_constants = true;
        let s = &session;
        Ok(Self {
            select: compile_one(&t.select, &def, s)?,
            update: compile_one(&t.update, &def, s)?,
            delete: compile_one(&t.delete, &def, s)?,
            select_new: compile_one(&t.select, &new, s)?,
            update_check: compile_one(&t.update_check, &new, s)?,
            insert_check: compile_one(&t.insert_check, &new, s)?,
            version: t.version,
            until: t.tree.then(|| Instant::now() + TREE_LIFE),
            session,
        })
    }

    /// Whether it still holds (a filter of subtree values lapses).
    pub(crate) fn live(&self) -> bool {
        self.until.is_none_or(|u| Instant::now() < u)
    }

    /// What `SELECT` (a visibility check) reads of the row.
    pub(crate) fn select_class(&self) -> Class {
        self.select.class()
    }

    /// Whether a read of the stored rows needs strings' values.
    fn values(&self) -> bool {
        [&self.select, &self.update, &self.delete]
            .iter()
            .any(|c| c.class() == Class::V)
    }

    /// `c` on `row`: `None` when it fails to evaluate.
    fn eval(&self, c: &Clause, row: &[Value]) -> Option<bool> {
        match c {
            Clause::Const(b) => Some(*b),
            Clause::Expr(x, _) => {
                let mut ctx = Ctx::new(&self.session);
                x.eval_bool(&mut ctx, row).ok()
            }
        }
    }

    /// Runs check `f` (given no rows first, then the keys' rows when it
    /// asks), reading `keys` from `db` once if it does.
    async fn run<T>(
        &self,
        db: &NsDb,
        keys: &[Vec<u8>],
        f: impl Fn(Option<&RowMap>) -> Option<Step<T>>,
    ) -> Checked<T> {
        let r = match f(None) {
            Some(Step::Done(t)) => Some(Ok((t, false))),
            Some(Step::Rows) => match db.key_rows(keys, self.values()).await {
                Err(e) => Some(Err(e)),
                Ok(got) => {
                    let map: RowMap = keys
                        .iter()
                        .zip(got)
                        .filter_map(|(k, r)| r.map(|r| (k.clone(), stored_row(k, r))))
                        .collect();
                    match f(Some(&map)) {
                        Some(Step::Done(t)) => Some(Ok((t, true))),
                        _ => None,
                    }
                }
            },
            None => None,
        };
        count(if r.is_some() { "hit" } else { "eval_error" });
        r
    }

    /// The keys of `keys` whose rows pass all of `clauses`: for conditions
    /// of `k` alone, every key that passes, whether or not it exists (a
    /// missing key reads as missing either way); else the existing keys
    /// that pass.
    fn passing(
        &self,
        keys: &[Vec<u8>],
        clauses: &[&Clause],
        rows: Option<&RowMap>,
    ) -> Option<Step<HashSet<Vec<u8>>>> {
        let class = clauses.iter().map(|c| c.class()).max().unwrap_or(Class::K);
        let mut out = HashSet::new();
        for k in keys {
            let kr;
            let row: &[Value] = if class == Class::K {
                kr = k_row(k);
                &kr
            } else {
                let Some(map) = rows else {
                    return Some(Step::Rows);
                };
                match map.get(k) {
                    Some(r) => r,
                    None => continue,
                }
            };
            let mut ok = true;
            for c in clauses {
                ok = ok && self.eval(c, row)?;
            }
            if ok {
                out.insert(k.clone());
            }
        }
        Some(Step::Done(out))
    }

    /// [`KeyFilter::visible`] over rows already read.
    pub(crate) fn visible_rows(
        &self,
        keys: &[Vec<u8>],
        rows: Option<&RowMap>,
    ) -> Option<Step<HashSet<Vec<u8>>>> {
        self.passing(keys, &[&self.select], rows)
    }

    /// [`KeyFilter::deletable`] over rows already read.
    pub(crate) fn deletable_rows(
        &self,
        keys: &[Vec<u8>],
        rows: Option<&RowMap>,
    ) -> Option<Step<HashSet<Vec<u8>>>> {
        self.passing(keys, &[&self.select, &self.delete], rows)
    }

    /// The keys of `keys` the session may see if they exist
    /// (`Guard::visible`).
    pub(crate) async fn visible(&self, db: &NsDb, keys: &[Vec<u8>]) -> Checked<HashSet<Vec<u8>>> {
        self.run(db, keys, |rows| self.visible_rows(keys, rows))
            .await
    }

    /// The keys of `keys` the session may delete if they exist
    /// (`Guard::deletable`): `SELECT`'s and `DELETE`'s `USING` pass.
    pub(crate) async fn deletable(&self, db: &NsDb, keys: &[Vec<u8>]) -> Checked<HashSet<Vec<u8>>> {
        self.run(db, keys, |rows| self.deletable_rows(keys, rows))
            .await
    }

    /// [`KeyFilter::write`] over rows already read.
    pub(crate) fn write_rows(
        &self,
        keys: &[Vec<u8>],
        value: Option<&[u8]>,
        rows: Option<&RowMap>,
    ) -> Option<Step<std::result::Result<(), &'static str>>> {
        let using = self.select.class().max(self.update.class());
        // The usual case: every key may be written whether or not it
        // exists, decided without a read.
        if using == Class::K {
            let mut all = true;
            for k in keys {
                let new = new_row(k, value);
                let kr = k_row(k);
                all = self.eval(&self.select, &kr)?
                    && self.eval(&self.update, &kr)?
                    && self.eval(&self.update_check, &new)?
                    && self.eval(&self.insert_check, &new)?;
                if !all {
                    break;
                }
            }
            if all {
                return Some(Step::Done(Ok(())));
            }
        }
        let Some(map) = rows else {
            return Some(Step::Rows);
        };
        for k in keys {
            if let Some(row) = map.get(k)
                && !(self.eval(&self.select, row)? && self.eval(&self.update, row)?)
            {
                return Some(Step::Done(Err("a key the session may not change")));
            }
        }
        for k in keys {
            if map.contains_key(k) && !self.eval(&self.update_check, &new_row(k, value))? {
                return Some(Step::Done(Err("the changed key fails WITH CHECK")));
            }
        }
        for k in keys {
            if !map.contains_key(k) && !self.eval(&self.insert_check, &new_row(k, value))? {
                return Some(Step::Done(Err("a new key fails WITH CHECK")));
            }
        }
        Some(Step::Done(Ok(())))
    }

    /// The write check of `keys` (sorted, distinct, none written earlier
    /// in the transaction; `value`: `Put`'s new string), as
    /// `Guard::check_write_in` answers it: `Err(why)` names the first
    /// refusal in its order (existing keys' `USING`, their `WITH CHECK`,
    /// new keys' `WITH CHECK`).
    pub(crate) async fn write(
        &self,
        db: &NsDb,
        keys: &[Vec<u8>],
        value: Option<&[u8]>,
    ) -> Checked<std::result::Result<(), &'static str>> {
        // The SQL path reads each key first, which refuses a key out of
        // the API's bounds.
        for k in keys {
            if let Err(e) = sprig_redis_engine::db::check_key(k) {
                return Some(Err(e));
            }
        }
        self.run(db, keys, |rows| self.write_rows(keys, value, rows))
            .await
    }

    /// [`KeyFilter::notify`] over rows already read.
    pub(crate) fn notify_rows(&self, key: &[u8], rows: Option<&RowMap>) -> Option<Step<bool>> {
        if self.eval(&self.select_new, &k_row(key))? {
            return Some(Step::Done(true));
        }
        if self.select.class() == Class::K && !self.eval(&self.select, &k_row(key))? {
            return Some(Step::Done(false));
        }
        let Some(map) = rows else {
            return Some(Step::Rows);
        };
        Some(Step::Done(match map.get(key) {
            Some(row) => self.eval(&self.select, row)?,
            None => false,
        }))
    }

    /// Whether a notification naming `key` reaches the session
    /// (`Guard::notify`): the row `(k, NULL, NULL, NULL)` passes `SELECT`'s
    /// `USING`, or the key exists and is visible.
    pub(crate) async fn notify(&self, db: &NsDb, key: &[u8]) -> Checked<bool> {
        let keys = [key.to_vec()];
        self.run(db, &keys, |rows| self.notify_rows(key, rows))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(s: &str, u: &str, d: &str, uc: &str, ic: &str) -> PolicyTexts {
        PolicyTexts {
            select: s.into(),
            update: u.into(),
            delete: d.into(),
            update_check: uc.into(),
            insert_check: ic.into(),
            version: 1,
            tree: false,
            session: Session::new(sprig_exec::Persona::MariaDb),
            no_backslash_escapes: false,
        }
    }

    fn all(s: &str) -> PolicyTexts {
        texts(s, s, s, s, s)
    }

    #[test]
    fn classes_follow_the_columns_read() {
        let f = KeyFilter::compile(&all("(`__sprig_kq`.`k` LIKE 'key:%')")).unwrap();
        assert_eq!(f.select_class(), Class::K);
        let f = KeyFilter::compile(&all("(`__sprig_kq`.`type` = 'string')")).unwrap();
        assert_eq!(f.select_class(), Class::M);
        let f = KeyFilter::compile(&all("(`__sprig_kq`.`expires_at` IS NULL)")).unwrap();
        assert_eq!(f.select_class(), Class::M);
        let f = KeyFilter::compile(&all(
            "(JSON_VALUE(`__sprig_kq`.`v`, '$.owner') = 'alice@%')",
        ))
        .unwrap();
        assert_eq!(f.select_class(), Class::V);
        // No permissive policy: FALSE, read nothing.
        let f = KeyFilter::compile(&all("FALSE")).unwrap();
        assert!(matches!(f.select, Clause::Const(false)));
        let f = KeyFilter::compile(&all("(1 = 1) AND (2 > 1)")).unwrap();
        assert!(matches!(f.select, Clause::Const(true)));
    }

    #[test]
    fn what_does_not_compile_stays_on_sql() {
        for t in [
            "(`__sprig_kq`.`k` IN (SELECT `key` FROM `acl` WHERE `u` = 'alice'))",
            "EXISTS (SELECT 1 FROM `__sprig_sys`.`__sprig_subtree_v`)",
            "(`__sprig_kq`.`k` = NO_SUCH_FUNCTION(1))",
            "(`__sprig_kq`.`k` = DATABASE())",
            "(`__sprig_kq`.`k` = CONCAT(USER(), ':x'))",
            "(`__sprig_kq`.`expires_at` > NOW())",
            "(`__sprig_kq`.`k` = @v)",
            "(`__sprig_kq`.`nope` = 1)",
            "(`__sprig_kq`.`k` = RAND())",
            "(`__sprig_kq`.`k` = 'a' COLLATE utf8mb4_general_ci)",
        ] {
            assert!(KeyFilter::compile(&all(t)).is_err(), "{t}");
        }
        let mut t = all("TRUE");
        t.no_backslash_escapes = true;
        assert!(KeyFilter::compile(&t).is_err());
        // One clause that doesn't compile keeps the whole table on SQL.
        assert!(
            KeyFilter::compile(&texts(
                "TRUE",
                "TRUE",
                "(`__sprig_kq`.`k` IN (SELECT 1))",
                "TRUE",
                "TRUE"
            ))
            .is_err()
        );
    }

    #[test]
    fn null_fails_as_in_where() {
        let f = KeyFilter::compile(&all("(`__sprig_kq`.`type` = 'string')")).unwrap();
        // A built row of a Redis command has no type: NULL, refused.
        assert_eq!(f.eval(&f.insert_check, &new_row(b"a", None)), Some(false));
        assert_eq!(
            f.eval(&f.insert_check, &new_row(b"a", Some(b"1"))),
            Some(true)
        );
        let f = KeyFilter::compile(&all("(`__sprig_kq`.`k` LIKE 'a%')")).unwrap();
        assert_eq!(f.eval(&f.select, &k_row(b"ab")), Some(true));
        assert_eq!(f.eval(&f.select, &k_row(b"ba")), Some(false));
        assert_eq!(f.eval(&f.select, &k_row(b"\xff\x00a")), Some(false));
    }

    #[test]
    fn subtree_filters_lapse() {
        let mut t = all("TRUE");
        assert!(KeyFilter::compile(&t).unwrap().live());
        t.tree = true;
        let f = KeyFilter::compile(&t).unwrap();
        assert!(f.live() && f.until.is_some());
    }
}
