//! Row-level security in the executor:
//! policy statements, the rewrite before a statement is planned, the
//! session's `@sprig_rls` context, and MariaDB's write checks.
//!
//! ```text
//! policy statement      → tenant::rls::statement, then the table's triggers on
//!                         every shard (sprig_ctl, DEFINER = the session's account)
//!                         and checks_version recorded in a second auth change
//! any other statement of a tenant with row-level security:
//!   @sprig_rls in the text                       → 39050
//!   the context (bypass, exempt tables, policy ids, bound values)
//!                                                → the session's user variable,
//!                                                  synced to every connection
//!   no table binds the session                   → unchanged
//!   SELECT, WITH, VALUES, TABLE, INSERT, REPLACE, UPDATE, DELETE, SET, DO,
//!   EXPLAIN of a statement, ANALYZE of a statement → sprig_sql::rls::inject
//!     a written table whose triggers are stale   → redeployed now, else 39366
//!   CALL, PREPARE, EXECUTE, HANDLER, CHECKSUM, LOAD DATA ... REPLACE,
//!   CREATE VIEW | PROCEDURE | FUNCTION | TRIGGER | EVENT | TABLE ... SELECT
//!     naming a protected table (or stored code with dynamic SQL) → 39366
//!   LOAD DATA into a protected table             → MariaDB's triggers check it
//!   DDL, SHOW, DESCRIBE of a table, transactions → unchanged
//! ```

#![allow(
    clippy::similar_names,
    clippy::many_single_char_names,
    clippy::trivially_copy_pass_by_ref,
    clippy::match_same_arms,
    clippy::assigning_clones,
    clippy::type_complexity,
    clippy::too_many_arguments,
    clippy::format_push_string,
    clippy::too_many_lines
)] // pedantic style lints: long step-by-step functions

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use sprig_auth::authz::rls::{RlsState, RlsStore};
use sprig_catalog::store::ObjectKind;
use sprig_catalog::{ChangeOpts, VersionKind};
use sprig_common::ids::ObjectId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::packets::OkPacket;
use sprig_sql::lex::{self, LexOptions, TokenKind, ident_value};
use sprig_sql::rls::stmt::PolicyStmt;
use sprig_sql::rls::triggers::CONTEXT_VAR;
use sprig_sql::rls::{inject, unsupported};

use super::PassSession;
use super::tenant::Step;
use crate::pipeline::{ExecCtx, ResultSink, RowFormat};
use crate::session::vars::VarValue;
use crate::tenant::rls::{PolicyAnswer, Resolve, SessionValues};

/// What a statement is, for the rewrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    /// Rewritten (or refused) by `inject`.
    Rewrite,
    /// Refused if it names a protected table.
    RefuseIfNamed,
    /// Stored code: refused if it names a protected table or runs dynamic
    /// SQL.
    StoredCode,
    /// `LOAD DATA` / `LOAD XML`.
    Load,
    /// Left alone.
    Skip,
}

fn words(text: &[u8], lex_opts: &LexOptions) -> Vec<(TokenKind, String)> {
    lex::lex(text, lex_opts)
        .map(|all| {
            all.iter()
                .filter(|t| !t.kind.is_trivia())
                .map(|t| {
                    let v = if t.kind.is_ident_like() {
                        String::from_utf8_lossy(&ident_value(t.bytes(text))).into_owned()
                    } else {
                        String::from_utf8_lossy(t.bytes(text)).into_owned()
                    };
                    (t.kind, v)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// What [`PassSession::rls_refused_names`] finds: the names a statement may
/// not name, the tainted views and code among them, and the code
/// `rls.backend_enforcement = views` covers.
type RefusedNames = (
    Vec<String>,
    std::collections::HashSet<String>,
    Vec<crate::tenant::rls::TaintedCode>,
);

/// Whether `SHOW INDEX` or `SHOW TABLE STATUS` in words `w` reaches one
/// of the `protected` tables (database, table): `SHOW INDEX FROM t [FROM
/// db]` (or `db.t`) names one; `SHOW TABLE STATUS [FROM db] [LIKE 'p']`
/// lists a database holding one (that the pattern matches; with `WHERE`,
/// any). Names compare without case, so a doubt refuses. `false` for any
/// other statement, and when no database is known (MariaDB answers 1046).
fn show_counts_hidden(
    w: &[(TokenKind, String)],
    current: Option<&str>,
    protected: &[(String, String)],
) -> bool {
    let up = |i: usize| {
        w.get(i)
            .filter(|(k, _)| *k == TokenKind::Word)
            .map(|(_, v)| v.to_ascii_uppercase())
            .unwrap_or_default()
    };
    let ident = |i: usize| {
        w.get(i)
            .filter(|(k, _)| matches!(k, TokenKind::Word | TokenKind::QuotedIdent))
            .map(|(_, v)| v.clone())
    };
    let is_from = |i: usize| matches!(up(i).as_str(), "FROM" | "IN");
    let same = |a: &str, b: &str| a.eq_ignore_ascii_case(b);
    if up(0) != "SHOW" {
        return false;
    }
    if up(1) == "TABLE" && up(2) == "STATUS" {
        let (db, mut i) = if is_from(3) {
            (ident(4), 5)
        } else {
            (current.map(str::to_owned), 3)
        };
        let Some(db) = db else {
            return false;
        };
        let pattern = if up(i) == "LIKE" {
            i += 1;
            w.get(i)
                .filter(|(k, _)| *k == TokenKind::String)
                .map(|(_, v)| unquote(v))
        } else {
            None
        };
        return protected
            .iter()
            .any(|(d, t)| same(d, &db) && pattern.as_deref().is_none_or(|p| like_matches(p, t)));
    }
    let at = if matches!(up(1).as_str(), "INDEX" | "INDEXES" | "KEYS") {
        1
    } else if matches!(up(2).as_str(), "INDEX" | "INDEXES" | "KEYS") {
        2
    } else {
        return false;
    };
    if !is_from(at + 1) {
        return false;
    }
    let Some(first) = ident(at + 2) else {
        return false;
    };
    let dotted = w.get(at + 3).is_some_and(|(_, v)| v == ".");
    let (mut db, table, next) = if dotted {
        (Some(first), ident(at + 4), at + 5)
    } else {
        (None, Some(first), at + 3)
    };
    if is_from(next) {
        db = ident(next + 1).or(db);
    }
    let (Some(db), Some(table)) = (db.or_else(|| current.map(str::to_owned)), table) else {
        return false;
    };
    protected
        .iter()
        .any(|(d, t)| same(d, &db) && same(t, &table))
}

/// A string literal's text without its quotes (no escapes beyond doubled
/// quotes and backslashes, enough for a `LIKE` pattern).
fn unquote(v: &str) -> String {
    let inner = v
        .strip_prefix(['\'', '"'])
        .and_then(|x| x.strip_suffix(['\'', '"']))
        .unwrap_or(v);
    inner.replace("''", "'").replace("\\\\", "\\")
}

/// SQL `LIKE` without case: `%` any run, `_` one character, `\` escapes.
fn like_matches(pattern: &str, s: &str) -> bool {
    fn go(p: &[char], s: &[char]) -> bool {
        match p.first() {
            None => s.is_empty(),
            Some('%') => (0..=s.len()).any(|i| go(&p[1..], &s[i..])),
            Some('_') => !s.is_empty() && go(&p[1..], &s[1..]),
            Some('\\') if p.len() > 1 => {
                !s.is_empty() && s[0].eq_ignore_ascii_case(&p[1]) && go(&p[2..], &s[1..])
            }
            Some(c) => !s.is_empty() && s[0].eq_ignore_ascii_case(c) && go(&p[1..], &s[1..]),
        }
    }
    let p: Vec<char> = pattern.chars().collect();
    let s: Vec<char> = s.chars().collect();
    go(&p, &s)
}

/// Whether words `w` name one of `names` (lower case): as an identifier,
/// or inside a string (the text of `PREPARE ... FROM '...'`).
fn names_any(w: &[(TokenKind, String)], names: &[String]) -> bool {
    w.iter().any(|(k, v)| {
        let v = v.to_lowercase();
        match k {
            TokenKind::Word | TokenKind::QuotedIdent => names.contains(&v),
            TokenKind::String => names.iter().any(|n| v.contains(n.as_str())),
            _ => false,
        }
    })
}

fn class(w: &[(TokenKind, String)]) -> Class {
    let up = |i: usize| {
        w.get(i)
            .filter(|(k, _)| *k == TokenKind::Word)
            .map(|(_, v)| v.to_ascii_uppercase())
            .unwrap_or_default()
    };
    let first = up(0);
    match first.as_str() {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "INSERT" | "REPLACE" | "UPDATE" | "DELETE"
        | "SET" | "DO" => Class::Rewrite,
        "" if w.first().is_some_and(|(_, v)| v == "(") => Class::Rewrite,
        "EXPLAIN" | "DESCRIBE" | "DESC" => {
            let second = up(1);
            if matches!(
                second.as_str(),
                "SELECT"
                    | "WITH"
                    | "INSERT"
                    | "REPLACE"
                    | "UPDATE"
                    | "DELETE"
                    | "FORMAT"
                    | "EXTENDED"
                    | "PARTITIONS"
                    | "ANALYZE"
                    | "TABLE"
                    | "VALUES"
                    | "FOR"
            ) || w.get(1).is_some_and(|(_, v)| v == "(")
            {
                Class::Rewrite
            } else {
                Class::Skip
            }
        }
        "ANALYZE" => {
            if matches!(up(1).as_str(), "TABLE" | "NO_WRITE_TO_BINLOG" | "LOCAL") {
                Class::Skip
            } else {
                Class::Rewrite
            }
        }
        "LOAD" => Class::Load,
        "CALL" | "PREPARE" | "EXECUTE" | "HANDLER" | "CHECKSUM" => Class::RefuseIfNamed,
        "CREATE" => {
            let rest: Vec<String> = (1..w.len().min(12)).map(up).collect();
            let code = rest.iter().any(|r| {
                matches!(
                    r.as_str(),
                    "VIEW" | "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT" | "PACKAGE"
                )
            });
            if code {
                Class::StoredCode
            } else if rest
                .first()
                .is_some_and(|r| r == "TABLE" || r == "TEMPORARY" || r == "OR")
                && w.iter()
                    .any(|(k, v)| *k == TokenKind::Word && v.eq_ignore_ascii_case("SELECT"))
            {
                Class::RefuseIfNamed
            } else {
                Class::Skip
            }
        }
        _ => Class::Skip,
    }
}

fn reserved_var() -> SprigError {
    SprigError::new(
        SprigCode::ReservedName,
        format!("'@{CONTEXT_VAR}' is a reserved name"),
    )
}

impl PassSession {
    /// Row-level security policy statements; `None` for any other text.
    pub(super) async fn tenant_policy(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        let (lex_opts, _) = self.lex_opts();
        let Some(parsed) = sprig_sql::rls::stmt::parse(text, &lex_opts) else {
            return Ok(None);
        };
        let status = |s: StatusFlags| {
            if more {
                s | StatusFlags::MORE_RESULTS_EXISTS
            } else {
                s
            }
        };
        let stmt: PolicyStmt = match parsed {
            Ok(s) => s,
            Err(e) => return self.fail(out, &e).await.map(Some),
        };
        let current = self.current_logical();
        let charset = cx.proto.collation;
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        if ts.principal.must_change_password {
            return self
                .fail(
                    out,
                    &SprigError::standard(
                        1820,
                        *b"HY000",
                        "You must reset your password using ALTER USER statement before \
                         executing this statement."
                            .to_owned(),
                    ),
                )
                .await
                .map(Some);
        }
        let cat = match ts.refresh().await {
            Ok(c) => c,
            Err(e) => return self.fail(out, &e).await.map(Some),
        };
        let r = Box::pin(crate::tenant::rls::statement(
            ts,
            &cat,
            &stmt,
            current.as_deref(),
            &lex_opts,
            charset,
        ))
        .await;
        let s = status(self.status());
        match r {
            Ok(PolicyAnswer::Rows(ans)) => {
                super::tenant::send_local(out, &ans, format, s).await?;
            }
            Ok(PolicyAnswer::Unchanged) => out.ok(OkPacket::new(s)).await?,
            Ok(PolicyAnswer::Changed { object, .. }) => {
                let mut ok = OkPacket::new(s);
                // Change sinks over the table aren't paused when its
                // policies come to bind their owners: their workers filter each batch for the owner.
                let deployed = Box::pin(self.deploy_checks(object)).await;
                if let Err(e) = deployed {
                    tracing::warn!(error = %e, "row-level security write checks not deployed");
                    if let Some(ts) = self.tenant.as_deref_mut() {
                        ts.warnings = Some(vec![crate::tenant::session::LocalWarning {
                            level: "Warning",
                            code: 39366,
                            message: format!(
                                "ER_SPRIG_RLS_UNSUPPORTED: the policy holds; writes to the \
                                 table are refused until MariaDB's checks are deployed ({e})"
                            ),
                        }]);
                    }
                    ok.warnings = 1;
                }
                out.ok(ok).await?;
            }
            Err(e) => return self.fail(out, &e).await.map(Some),
        }
        Ok(Some(Step {
            errored: false,
            status: Some(s),
        }))
    }

    /// Records that `object`'s write checks are current: an engine table,
    /// a MongoDB collection and a key-value namespace check their policies
    /// themselves (only the table's invisible columns are noted). Any other
    /// table would be MariaDB's (none since SE445): 39960.
    pub(super) async fn deploy_checks(&mut self, object: ObjectId) -> Result<()> {
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Err(SprigError::internal("no tenant"));
        };
        let cat = ts.refresh().await?;
        let state = RlsState::of(&cat)
            .cloned()
            .ok_or_else(|| SprigError::internal("row-level security isn't loaded"))?;
        let Some(sec) = state.security(object).copied() else {
            return Ok(());
        };
        let obj = cat
            .objects
            .get(object)
            .cloned()
            .ok_or_else(|| SprigError::internal("the policy's table is gone"))?;
        let tenant = ts.tenant;
        let svc = Arc::clone(ts.services());
        // A table of the storage engine has no MariaDB table to put views
        // and triggers on: the engine checks `WITH CHECK` itself on every
        // write (the session's policies come with the statement), and reads
        // are filtered by the rewrite. Only its invisible columns and the
        // version the checks are current for are recorded.
        // A MongoDB collection likewise: the document store applies its
        // policies itself (`sprig_doc::docstore::guard`); and a key-value
        // namespace on the engine (its guard: `http::kv::guard`).
        let collection = matches!(
            obj.kind,
            sprig_catalog::store::ObjectKind::Collection
                | sprig_catalog::store::ObjectKind::KvNamespace
        );
        if let Some(text) = crate::engine::catalog::of(&cat)
            .filter(|e| e.tables.contains_key(&object))
            .map(|e| e.texts.get(&object).map(ToString::to_string))
            .or(collection.then_some(None))
        {
            let hidden: Vec<String> = text
                .and_then(|t| crate::engine::define::parse_stored(&t).ok())
                .map(|d| {
                    d.cols
                        .iter()
                        .filter(|c| c.invisible)
                        .map(|c| c.name.to_lowercase())
                        .collect()
                })
                .unwrap_or_default();
            crate::tenant::rls::hidden_set(tenant.0, object.0, hidden);
            let mut change = svc
                .auth
                .change_with(tenant, VersionKind::Auth, ChangeOpts::default())
                .await?;
            let r = {
                let q = change.tx().records();
                RlsStore::new()
                    .checks_deployed(q, object, sec.changed_version)
                    .await
            };
            return match r {
                Ok(()) => {
                    let v = change.commit().await?;
                    if let Some(ts) = self.tenant.as_deref_mut() {
                        crate::tenant::rls::await_auth(ts, v).await;
                    }
                    Ok(())
                }
                Err(e) => {
                    let _ = change.rollback().await;
                    let _ = svc.auth.settle(tenant, VersionKind::Auth).await;
                    Err(e)
                }
            };
        }
        // Any other table would be MariaDB's: there are none since every
        // database is the engine's (SE445), and its views and triggers went
        // with the MariaDB backend.
        Err(super::no_backend())
    }

    /// Whether `object`'s write checks are in place: an engine table, a
    /// MongoDB collection and a key-value namespace check their policies
    /// themselves, so there is nothing to verify. Any other table would be
    /// MariaDB's (none since SE445): 39960.
    ///
    /// # Errors
    /// 39960 for a table that isn't the engine's.
    pub(super) fn ensure_checks(&self, object: ObjectId) -> Result<()> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(());
        };
        let Some(cat) = ts.catalog().cloned() else {
            return Ok(());
        };
        if RlsState::of(&cat)
            .and_then(|s| s.security(object))
            .is_none()
        {
            return Ok(());
        }
        if crate::engine::catalog::of(&cat).is_some_and(|e| e.tables.contains_key(&object))
            || cat.objects.get(object).is_some_and(|o| {
                matches!(
                    o.kind,
                    sprig_catalog::store::ObjectKind::Collection
                        | sprig_catalog::store::ObjectKind::KvNamespace
                )
            })
        {
            return Ok(());
        }
        Err(super::no_backend())
    }

    /// The session's policy predicate on table `db.table` for `cmds`, its
    /// columns qualified with `qual` and the session's values bound: the
    /// filter on an inheritable table's merged records. `None` when the table's policies
    /// don't bind the session (or an internal exempt session).
    ///
    /// # Errors
    /// The policy's (39364), the subtree binding's.
    pub(super) async fn rls_predicate(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        table: &str,
        qual: &str,
        cmds: &[sprig_sql::rls::Cmd],
    ) -> Result<Option<String>> {
        Box::pin(self.rls_row_predicate(session, db, table, qual, cmds, None)).await
    }

    /// [`Self::rls_predicate`], or with `check` some command bit
    /// (`sprig_auth::authz::rls::cmd`) the `WITH CHECK` condition on the
    /// rows that command writes into `db.table` (`Resolve::new_row_check`):
    /// the `KeyValue` API's guard on a namespace evaluates both.
    ///
    /// # Errors
    /// The policy's (39364), the subtree binding's.
    pub(super) async fn rls_row_predicate(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        table: &str,
        qual: &str,
        cmds: &[sprig_sql::rls::Cmd],
        check: Option<u8>,
    ) -> Result<Option<String>> {
        if crate::tenant::rls::is_exempt(session) {
            return Ok(None);
        }
        let (lex, _) = self.lex_opts();
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        let Some(cat) = ts.catalog().cloned() else {
            return Ok(None);
        };
        if !RlsState::of(&cat).is_some_and(RlsState::any_enabled) {
            return Ok(None);
        }
        let p = crate::tenant::authz::privileges(ts, &cat);
        let Some(rls) = p.row_policies() else {
            return Ok(None);
        };
        if rls.is_empty() {
            return Ok(None);
        }
        let mut values = SessionValues::of(ts, &cat);
        Box::pin(crate::tenant::rls::bind_tree(ts, &cat, &rls, &mut values)).await?;
        let lctn = ts.lower_case_table_names();
        let none = std::collections::HashSet::new();
        let temp = |_: Option<&str>, _: &str| false;
        let r = Resolve::new(&cat, &rls, None, lctn, &temp, &values, lex, &none);
        let Some(k) = sprig_sql::rls::Resolver::protected(&r, Some(db), table) else {
            return Ok(None);
        };
        match check {
            Some(bit) => r.new_row_check(k, bit, qual).map(Some),
            None => sprig_sql::rls::Resolver::predicate(&r, k, cmds, qual).map(Some),
        }
    }

    /// The five conditions row-level security's key filter evaluates on
    /// `db`.`table` (a Redis database's or namespace's key table,
    /// `http::kv::keyfilter`, SE1430), each rendered as
    /// [`Self::rls_row_predicate`] renders it, from one set of the
    /// session's values at one catalog snapshot; with the expression
    /// engine's view of the session (`collation`: its handshake's).
    /// `Ok(None)`: no policy binds the session there.
    ///
    /// # Errors
    /// The policy's (39364), the subtree binding's.
    pub(super) async fn rls_policy_texts(
        &mut self,
        session: sprig_common::ids::ConnId,
        db: &str,
        table: &str,
        qual: &str,
        collation: u16,
    ) -> Result<Option<crate::tenant::rls::PolicyTexts>> {
        use sprig_auth::authz::rls::cmd;
        use sprig_sql::rls::Cmd;
        if crate::tenant::rls::is_exempt(session) {
            return Ok(None);
        }
        let (lex, _) = self.lex_opts();
        let mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
        let login;
        let sv = if let Some(v) = self.sv() {
            v
        } else {
            login = crate::session::vars::SessionVars::login(self.persona, collation, None);
            &login
        };
        let get = |k: &str| sv.vars.get(k).map(String::as_str);
        // As the engine path's statements see the session
        // (`engine_vars_read`).
        let seed = crate::engine::general::Seed::from_vars(
            mysql,
            &crate::engine::assign::Env::from_vars(mysql, get("sql_mode"), get("time_zone")),
            |k: &str| match (k, &sv.client_sql_mode) {
                ("sql_mode", Some(m)) if mysql => Some(m.as_str()),
                _ => get(k),
            },
        );
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        let Some(cat) = ts.catalog().cloned() else {
            return Ok(None);
        };
        if !RlsState::of(&cat).is_some_and(RlsState::any_enabled) {
            return Ok(None);
        }
        let p = crate::tenant::authz::privileges(ts, &cat);
        let Some(rls) = p.row_policies() else {
            return Ok(None);
        };
        if rls.is_empty() {
            return Ok(None);
        }
        let mut values = SessionValues::of(ts, &cat);
        Box::pin(crate::tenant::rls::bind_tree(ts, &cat, &rls, &mut values)).await?;
        let tree = values.subtree.is_some() || values.managed.is_some();
        let lctn = ts.lower_case_table_names();
        let none = std::collections::HashSet::new();
        let temp = |_: Option<&str>, _: &str| false;
        let r = Resolve::new(&cat, &rls, None, lctn, &temp, &values, lex, &none);
        let Some(k) = sprig_sql::rls::Resolver::protected(&r, Some(db), table) else {
            return Ok(None);
        };
        let using = |c: Cmd| sprig_sql::rls::Resolver::predicate(&r, k, &[c], qual);
        Ok(Some(crate::tenant::rls::PolicyTexts {
            select: using(Cmd::Select)?,
            update: using(Cmd::Update)?,
            delete: using(Cmd::Delete)?,
            update_check: r.new_row_check(k, cmd::UPDATE, qual)?,
            insert_check: r.new_row_check(k, cmd::INSERT, qual)?,
            version: cat.version,
            tree,
            session: seed.session,
            no_backslash_escapes: lex.no_backslash_escapes,
        }))
    }

    /// The names a statement of the session may not name under its
    /// row-level security: the protected tables that bind it, and views and
    /// stored code over them (also returned on their own), and among those
    /// the code `rls.backend_enforcement = views` covers.
    async fn rls_refused_names(
        &mut self,
        cat: &Arc<sprig_catalog::TenantCatalog>,
        rls: &sprig_auth::authz::rls::SessionRls,
    ) -> Result<RefusedNames> {
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok((Vec::new(), std::collections::HashSet::new(), Vec::new()));
        };
        let mut names: Vec<String> = rls
            .tables
            .keys()
            .filter_map(|o| cat.objects.get(*o))
            .map(|o| o.name.to_lowercase())
            .collect();
        let tainted = crate::tenant::rls::tainted(ts, cat, &names).await?;
        // Views and stored code reading protected tables under
        // `rls.backend_enforcement = views` (MariaDB pointed them at the
        // policy views; none are pointed since SE445, so they stay refused).
        let svc2 = Arc::clone(ts.services());
        let fixable: Vec<crate::tenant::rls::TaintedCode> = tainted
            .code
            .iter()
            .filter(|c| {
                !c.dynamic
                    && matches!(
                        c.kind,
                        ObjectKind::View
                            | ObjectKind::Procedure
                            | ObjectKind::Function
                            | ObjectKind::Trigger
                    )
                    && crate::tenant::rls::enforcement(&svc2, cat, c.db) == "views"
            })
            .cloned()
            .collect();
        let tainted = tainted.names;
        names.extend(tainted.iter().cloned());
        Ok((names, tainted, fixable))
    }

    /// The rewrite before planning (see the module docs): the text to plan
    /// instead, if it changed.
    ///
    /// # Errors
    /// 39050, 39366, 39364.
    #[allow(clippy::too_many_lines)] // one step per check, in order
    pub(super) async fn tenant_rls(
        &mut self,
        cx: &ExecCtx<'_>,
        text: &Bytes,
        lex_opts: &LexOptions,
    ) -> Result<Option<Bytes>> {
        // Stored policies and deployed checks from older builds (once per
        // tenant and auth version).
        Box::pin(self.rls_refresh()).await;
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok(None);
        };
        ts.rls.covered.clear();
        if sprig_sql::rls::inject::names_context_variable(text, lex_opts) {
            return Err(reserved_var());
        }
        // The session functions a statement calls itself (`SELECT
        // SPRIG_CLAIM('org')`): bound as in policies, whether or not the
        // tenant uses row-level security. Stored code and views keep the
        // call (binding it would freeze the creator's values).
        if text.windows(6).any(|w| w.eq_ignore_ascii_case(b"SPRIG_"))
            && let Ok(utf8) = std::str::from_utf8(text)
            && class(&words(text, lex_opts)) == Class::Rewrite
            && let Some(cat) = ts.catalog().cloned()
            && let Some(bound) =
                crate::tenant::rls::bind_session_functions(ts, &cat, utf8, lex_opts).await?
        {
            let t = Bytes::from(bound);
            return Ok(Some(
                Box::pin(self.tenant_rls(cx, &t, lex_opts))
                    .await?
                    .unwrap_or(t),
            ));
        }
        // `information_schema.SPRIG_ROW_POLICIES`: the session's rows, inline.
        if let Some(t) = crate::tenant::rls::inline_view(ts, text, lex_opts) {
            let t = Bytes::from(t);
            return Ok(Some(
                Box::pin(self.tenant_rls(cx, &t, lex_opts))
                    .await?
                    .unwrap_or(t),
            ));
        }
        let Some(cat) = ts.catalog().cloned() else {
            return Ok(None);
        };
        let Some(state) = RlsState::of(&cat) else {
            return Ok(None);
        };
        if !state.any_enabled() {
            return Ok(None);
        }
        let p = crate::tenant::authz::privileges(ts, &cat);
        let Some(rls) = p.row_policies() else {
            return Ok(None);
        };
        let mut values = SessionValues::of(ts, &cat);
        // The subtree functions' tenant sets.
        crate::tenant::rls::bind_tree(ts, &cat, &rls, &mut values).await?;
        // An internal exempt session (a search seed): no filter, and
        // MariaDB's checks see a bypass.
        let exempt = crate::tenant::rls::is_exempt(cx.session.id);
        let context = if exempt {
            let mut all = (*rls).clone();
            all.bypass = true;
            values.context(&all)
        } else {
            values.context(&rls)
        };
        // The contexts of wrapped definer routines' definers, which
        // those routines switch to while they run: the engine catalog's.
        let accounts = crate::tenant::rls::engine_definers(&cat);
        // Their subtree sets, when a policy of the tenant names the
        // subtree functions (definers are the tenant's users: its subtree).
        let names_tree = !accounts.is_empty()
            && state.rows().policies.iter().any(|p| {
                [p.using_expr.as_deref(), p.check_expr.as_deref()]
                    .into_iter()
                    .flatten()
                    .any(|e| e.to_ascii_uppercase().contains("SPRIG_TENANT_"))
            });
        let tree = if names_tree {
            match crate::tenant::rls::tree_binding(ts, &cat).await {
                Ok(t) => Some(t),
                Err(e) => {
                    // The definers' sets stay empty: their subtree
                    // policies show nothing.
                    tracing::warn!(error = %e, "definers' tenant subtree not read");
                    None
                }
            }
        } else {
            None
        };
        let context = match crate::tenant::rls::definer_contexts(&cat, &accounts, tree.as_ref()) {
            Some(d) => {
                let mut v: serde_json::Value =
                    serde_json::from_str(&context).unwrap_or(serde_json::Value::Null);
                if let Some(o) = v.as_object_mut() {
                    o.insert("d".to_owned(), d);
                }
                v.to_string()
            }
            None => context,
        };
        self.sv_init(cx)
            .user_vars
            .insert(CONTEXT_VAR.to_owned(), VarValue::Text(context.into_bytes()));
        if rls.is_empty() {
            return Ok(None);
        }
        if exempt {
            if let Some(ts) = self.tenant.as_deref_mut() {
                ts.rls.covered = rls.tables.keys().copied().collect();
            }
            return Ok(None);
        }
        let current = self.current_logical();
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok(None);
        };
        let w = words(text, lex_opts);
        // Metadata that counts hidden rows: `NULL` for protected tables.
        let protected_names: Vec<(String, String)> = rls
            .tables
            .keys()
            .filter_map(|o| {
                let obj = cat.objects.get(*o)?;
                let db = cat.databases.get(obj.db_id)?;
                Some((db.name.clone(), obj.name.clone()))
            })
            .collect();
        let svc = Arc::clone(ts.services());
        let mysql = self.persona == sprig_proto_mysql::Persona::MySql84;
        let cols = |v: &str| {
            mysql
                .then(|| crate::tenant::rls::mysql84_columns(v))
                .flatten()
                .or_else(|| svc.columns.columns(v).map(<[String]>::to_vec))
        };
        let masked = crate::tenant::rls::mask_metadata(text, lex_opts, &cols, &protected_names)
            .map(Bytes::from);
        let changed = masked.is_some();
        let text: &Bytes = masked.as_ref().unwrap_or(text);
        let w = if changed { words(text, lex_opts) } else { w };
        let same = |t: &Bytes| changed.then(|| t.clone());
        // SHOW TABLE STATUS and SHOW INDEX report row counts and
        // cardinalities MariaDB measured over hidden rows.
        let up = |i: usize| {
            w.get(i)
                .map(|(_, v)| v.to_ascii_uppercase())
                .unwrap_or_default()
        };
        // Only those that reach a protected table are refused: an index
        // of another table, or the status of a database without one,
        // counts no hidden row.
        let _ = up;
        if show_counts_hidden(&w, current.as_deref(), &protected_names) {
            return Err(unsupported(
                "SHOW TABLE STATUS or SHOW INDEX for a session bound by row-level security \
                 (they count hidden rows; information_schema.TABLES and STATISTICS show the \
                 rest)",
            ));
        }
        let lctn = ts.lower_case_table_names();
        let (names, tainted, fixable) = self.rls_refused_names(&cat, &rls).await?;
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok(None);
        };
        // A protected name as an identifier, or inside a string (the text
        // of PREPARE ... FROM '...').
        let named = names_any(&w, &names);
        let c = class(&w);
        match c {
            Class::Skip => return Ok(same(text)),
            Class::RefuseIfNamed if named => {
                return Err(unsupported(
                    "a statement whose effect on a protected table the gateway can't filter",
                ));
            }
            Class::RefuseIfNamed => return Ok(same(text)),
            Class::StoredCode => {
                // A procedure, function, trigger or event runs each statement
                // under the policies of whoever it runs as (SE1766): only a
                // view over a protected table (the planner expands it past
                // the rewrite) or dynamic SQL is refused.
                let routine = w
                    .iter()
                    .skip(1)
                    .take(12)
                    .filter(|(k, _)| *k == TokenKind::Word)
                    .map(|(_, v)| v.to_ascii_uppercase())
                    .find(|v| {
                        matches!(
                            v.as_str(),
                            "VIEW" | "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT" | "PACKAGE"
                        )
                    })
                    .is_some_and(|v| {
                        matches!(v.as_str(), "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT")
                    });
                let dynamic = w.iter().any(|(k, v)| {
                    *k == TokenKind::Word
                        && (v.eq_ignore_ascii_case("PREPARE")
                            || v.eq_ignore_ascii_case("IMMEDIATE"))
                });
                // Under policy views, code naming a protected table reads the
                // views: only dynamic SQL stays refused.
                let viewed = named
                    && !dynamic
                    && rls
                        .tables
                        .keys()
                        .all(|o| crate::tenant::rls::views_on(ts.services(), &cat, *o));
                if (named && !viewed && !routine) || dynamic {
                    return Err(unsupported(
                        "a view over a protected table, or stored code running dynamic SQL, for a \
                         session bound by row-level security",
                    ));
                }
                return Ok(same(text));
            }
            Class::Load => {
                if !named {
                    return Ok(same(text));
                }
                if w.iter()
                    .any(|(k, v)| *k == TokenKind::Word && v.eq_ignore_ascii_case("REPLACE"))
                {
                    return Err(unsupported("LOAD DATA ... REPLACE into a protected table"));
                }
                // INTO TABLE [db.]t: MariaDB's triggers check every row.
                let at = w
                    .iter()
                    .position(|(k, v)| *k == TokenKind::Word && v.eq_ignore_ascii_case("TABLE"))
                    .ok_or_else(|| unsupported("LOAD DATA without INTO TABLE"))?;
                let (db, t) = if w.get(at + 2).is_some_and(|(_, v)| v == ".") {
                    (
                        w.get(at + 1).map(|x| x.1.clone()),
                        w.get(at + 3).map(|x| x.1.clone()),
                    )
                } else {
                    (None, w.get(at + 1).map(|x| x.1.clone()))
                };
                let t = t.unwrap_or_default();
                let temp = |d: Option<&str>, n: &str| ts.is_temp(d, n);
                let r = Resolve::new(
                    &cat,
                    &rls,
                    current.as_deref(),
                    lctn,
                    &temp,
                    &values,
                    *lex_opts,
                    &tainted,
                );
                if let Some(k) = sprig_sql::rls::Resolver::protected(&r, db.as_deref(), &t) {
                    let o = r.keys.borrow()[k];
                    if rls.tables.get(&o).is_some_and(|x| !x.checks_current) {
                        return Err(unsupported(
                            "writing a protected table before its MariaDB checks are deployed",
                        ));
                    }
                    ts.rls.covered.push(o);
                }
                return Ok(same(text));
            }
            Class::Rewrite => {}
        }
        let src = std::str::from_utf8(text)
            .map_err(|_| unsupported("a statement over a protected table that isn't UTF-8"))?;
        // A statement the inheritance layer generated reads inheritable
        // tables as the layers of merged views it filtered on the merged
        // records.
        let internal = ts.types.internal && ts.inherit.generated;
        // The resolver isn't `Send`: everything it touches ends here.
        let (inj, covered, stale, needs_checks, merged) = {
            let temp = |d: Option<&str>, n: &str| ts.is_temp(d, n);
            let r = Resolve::new(
                &cat,
                &rls,
                current.as_deref(),
                lctn,
                &temp,
                &values,
                *lex_opts,
                &tainted,
            )
            .with_merged_layers(internal);
            let inj = inject(src, lex_opts, &r)?;
            let Some(inj) = inj else {
                return Ok(same(text));
            };
            let keys = r.keys.borrow().clone();
            let pick = |v: &[usize]| -> Vec<ObjectId> {
                v.iter().filter_map(|k| keys.get(*k).copied()).collect()
            };
            let filtered = pick(&inj.filtered);
            let written = pick(&inj.written);
            let merged = pick(&inj.merged);
            let stale: Vec<ObjectId> = written
                .iter()
                .chain(filtered.iter())
                .filter(|o| rls.tables.get(o).is_some_and(|x| !x.checks_current))
                .copied()
                .collect();
            let needs_checks = !written.is_empty()
                || w.first().is_some_and(|(_, v)| {
                    v.eq_ignore_ascii_case("UPDATE") || v.eq_ignore_ascii_case("DELETE")
                });
            let mut covered = filtered.clone();
            covered.extend(written.iter().copied());
            covered.extend(merged.iter().copied());
            covered.extend(crate::tenant::rls::policy_reads(&cat, &filtered, lex_opts));
            (inj, covered, stale, needs_checks, merged)
        };
        if !merged.is_empty() {
            // Stored code pointed at the policy views would read the merged
            // tables' rows unfiltered while the context lets their layers
            // through.
            let calls = fixable.iter().any(|c| {
                let n = c.name.to_lowercase();
                w.iter().any(|(k, v)| {
                    matches!(k, TokenKind::Word | TokenKind::QuotedIdent) && v.to_lowercase() == n
                })
            });
            if calls {
                return Err(unsupported(
                    "stored code reading a protected table, in a statement reading an \
                     inheritable table, for a session bound by row-level security",
                ));
            }
            // MariaDB's policy views let these tables' rows through for this
            // statement only (the context's "m"; the triggers never read it).
            if let Some(bs) = self.sv_mut()
                && let Some(VarValue::Text(t)) = bs.user_vars.get(CONTEXT_VAR).cloned()
            {
                let mut v: serde_json::Value =
                    serde_json::from_slice(&t).unwrap_or(serde_json::Value::Null);
                if let Some(o) = v.as_object_mut() {
                    o.insert(
                        sprig_sql::rls::triggers::MERGED_LAYERS_KEY.to_owned(),
                        serde_json::Value::from(merged.iter().map(|x| x.0).collect::<Vec<_>>()),
                    );
                    bs.user_vars.insert(
                        CONTEXT_VAR.to_owned(),
                        VarValue::Text(v.to_string().into_bytes()),
                    );
                }
            }
            metrics::counter!("sprig_rls_merged_reads_total").increment(1);
        }
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok(None);
        };
        ts.rls.covered = covered.clone();
        if needs_checks {
            let bound: Vec<ObjectId> = covered
                .iter()
                .filter(|o| rls.tables.contains_key(o) && !stale.contains(o))
                .copied()
                .collect();
            for o in bound {
                if let Err(e) = self.ensure_checks(o) {
                    tracing::warn!(error = %e, "row-level security write checks not verified");
                    return Err(unsupported(
                        "writing a protected table whose MariaDB checks can't be verified",
                    ));
                }
            }
        }
        if needs_checks && !stale.is_empty() {
            for o in &stale {
                if let Err(e) = Box::pin(self.deploy_checks(*o)).await {
                    tracing::warn!(error = %e, "row-level security write checks not deployed");
                    return Err(unsupported(
                        "writing a protected table before its MariaDB checks are deployed",
                    ));
                }
            }
            if let Some(ts) = self.tenant.as_deref_mut() {
                ts.rls.covered = covered;
            }
        }
        metrics::counter!("sprig_rls_rewrites_total", "protocol" => "mysql").increment(1);
        Ok(Some(Bytes::from(inj.sql.into_bytes())))
    }
}

/// What [`PassSession::rls_refresh`] last did for a tenant on this gateway.
#[derive(Debug, Clone, Copy)]
struct Refreshed {
    /// The auth version it ran at.
    version: u64,
    /// When.
    at: std::time::Instant,
    /// Whether it finished without an error.
    ok: bool,
    /// Whether every protected table's deployment was checked (once per
    /// process).
    probed: bool,
}

fn refreshed() -> &'static std::sync::Mutex<HashMap<u64, Refreshed>> {
    static R: std::sync::OnceLock<std::sync::Mutex<HashMap<u64, Refreshed>>> =
        std::sync::OnceLock::new();
    R.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

impl PassSession {
    /// Brings what the catalog and MariaDB hold of the tenant's
    /// row-level security up to this build, at a user session's statement:
    /// once per tenant and auth version on this gateway, and again a minute
    /// after a failure.
    ///
    /// ```text
    /// policies whose MongoDB forms compile to other SQL now
    ///   → their rows rewritten, their tables' checks marked stale
    ///     (tenant::rls::recompile_policies; idempotent across gateways)
    /// the tables of the rows this gateway rewrote, and once per process
    ///   those whose checks are behind their policies (a deployment that
    ///   didn't finish)
    ///   → deploy_checks: views, change topic view, then triggers
    /// once per process: every other deployed table checked
    ///   → ensure_checks redeploys one of an older format
    /// ```
    ///
    /// Each step is safe to stop at any point: the rewrite already applies
    /// the new SQL (loaded so), a stale table stays stale in the catalog
    /// until its deployment is recorded, and an unlabelled trigger marks a
    /// deployment that didn't finish.
    pub(super) async fn rls_refresh(&mut self) {
        let Some(ts) = self.tenant.as_deref() else {
            return;
        };
        if ts.principal.user_id.is_none() {
            return;
        }
        let Some(cat) = ts.catalog().cloned() else {
            return;
        };
        if !RlsState::of(&cat).is_some_and(RlsState::is_migrated) {
            return;
        }
        let tenant = ts.tenant.0;
        let probed = {
            let mut m = refreshed()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let prev = m.get(&tenant).copied();
            if let Some(p) = prev
                && (p.version > cat.auth_version
                    || (p.version == cat.auth_version
                        && (p.ok || p.at.elapsed() < std::time::Duration::from_secs(60))))
            {
                return;
            }
            let probed = prev.is_some_and(|p| p.probed);
            // Taken now: other sessions of the tenant go on meanwhile.
            m.insert(
                tenant,
                Refreshed {
                    version: cat.auth_version,
                    at: std::time::Instant::now(),
                    ok: false,
                    probed,
                },
            );
            probed
        };
        let r = Box::pin(self.rls_refresh_now(&cat, !probed)).await;
        if let Err(e) = &r {
            tracing::warn!(tenant, error = %e, "row-level security not brought up to this build yet; again in a minute");
        }
        refreshed()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                tenant,
                Refreshed {
                    version: cat.auth_version,
                    at: std::time::Instant::now(),
                    ok: r.is_ok(),
                    probed: probed || r.is_ok(),
                },
            );
    }

    async fn rls_refresh_now(
        &mut self,
        cat: &Arc<sprig_catalog::TenantCatalog>,
        probe: bool,
    ) -> Result<()> {
        let Some(ts) = self.tenant.as_deref_mut() else {
            return Ok(());
        };
        let mut stale = crate::tenant::rls::recompile_policies(ts, cat).await?;
        let cat = ts.catalog().cloned().unwrap_or_else(|| Arc::clone(cat));
        let Some(state) = RlsState::of(&cat).cloned() else {
            return Ok(());
        };
        // Once per process, tables whose checks are behind their policies:
        // a gateway stopped between a change and its deployment (later
        // runs leave those to the gateway making the change, so a policy
        // change isn't deployed by every gateway at once).
        if probe {
            stale.extend(
                state
                    .rows()
                    .security
                    .iter()
                    .filter(|s| !s.checks_current() && (s.enabled || s.checks_version > 0))
                    .map(|s| s.object_id),
            );
        }
        stale.sort_unstable();
        stale.dedup();
        let mut failed = None;
        for o in &stale {
            if let Err(e) = Box::pin(self.deploy_checks(*o)).await {
                tracing::warn!(object = o.0, error = %e, "row-level security checks not redeployed");
                failed = Some(e);
            }
        }
        if !stale.is_empty() {
            tracing::info!(
                tables = stale.len(),
                "row-level security checks behind their policies redeployed"
            );
        }
        if probe {
            let deployed: Vec<ObjectId> = state
                .rows()
                .security
                .iter()
                .filter(|s| s.enabled && s.checks_version > 0 && !stale.contains(&s.object_id))
                .map(|s| s.object_id)
                .collect();
            for o in deployed {
                if let Err(e) = self.ensure_checks(o) {
                    tracing::warn!(object = o.0, error = %e, "row-level security checks not verified");
                    failed = Some(e);
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(s: &str) -> Class {
        class(&words(s.as_bytes(), &LexOptions::mariadb()))
    }

    #[test]
    fn show_metadata_is_refused_only_for_protected_tables() {
        let p = vec![("db_x".to_owned(), "notes".to_owned())];
        let r = |sql: &str, cur: Option<&str>| {
            show_counts_hidden(&words(sql.as_bytes(), &LexOptions::mariadb()), cur, &p)
        };
        // Another database's table, or another table: allowed.
        assert!(!r("SHOW INDEX FROM fx", Some("db_y")));
        assert!(!r("SHOW INDEX FROM fx", Some("db_x")));
        assert!(!r("SHOW TABLE STATUS", Some("db_y")));
        assert!(!r("SHOW TABLE STATUS FROM db_y", Some("db_x")));
        assert!(!r("SHOW TABLE STATUS LIKE 'fx%'", Some("db_x")));
        assert!(!r("SHOW INDEX FROM notes", None));
        // The protected table, however it is named: refused.
        assert!(r("SHOW INDEX FROM notes", Some("db_x")));
        assert!(r("show keys in `Notes` from db_x", Some("db_y")));
        assert!(r("SHOW INDEXES FROM db_x.notes", None));
        assert!(r("SHOW EXTENDED INDEX FROM notes IN db_x", None));
        assert!(r("SHOW TABLE STATUS", Some("db_x")));
        assert!(r("SHOW TABLE STATUS IN db_x LIKE 'no%'", None));
        assert!(r("SHOW TABLE STATUS FROM db_x WHERE Name = 'fx'", None));
        assert!(!r("SELECT 1", Some("db_x")));
        assert!(like_matches("n_t\\_s", "not_s"));
        assert!(!like_matches("n_t\\_s", "notes"));
    }

    #[test]
    fn statements_are_classified() {
        assert_eq!(c("select 1"), Class::Rewrite);
        assert_eq!(c("(SELECT 1) UNION (SELECT 2)"), Class::Rewrite);
        assert_eq!(c("EXPLAIN SELECT * FROM t"), Class::Rewrite);
        assert_eq!(c("EXPLAIN t"), Class::Skip);
        assert_eq!(c("DESCRIBE t"), Class::Skip);
        assert_eq!(c("ANALYZE TABLE t"), Class::Skip);
        assert_eq!(c("ANALYZE SELECT * FROM t"), Class::Rewrite);
        assert_eq!(c("CREATE VIEW v AS SELECT 1"), Class::StoredCode);
        assert_eq!(
            c("CREATE DEFINER=CURRENT_USER PROCEDURE p() BEGIN END"),
            Class::StoredCode
        );
        assert_eq!(c("CREATE TABLE x AS SELECT * FROM t"), Class::RefuseIfNamed);
        assert_eq!(c("CREATE TABLE x LIKE t"), Class::Skip);
        assert_eq!(c("LOAD DATA LOCAL INFILE 'f' INTO TABLE t"), Class::Load);
        assert_eq!(c("CALL p()"), Class::RefuseIfNamed);
        assert_eq!(c("ALTER TABLE t ADD c INT"), Class::Skip);
        assert_eq!(c("SET @a = 1"), Class::Rewrite);
    }
}
