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
use sprig_common::ids::{ClusterId, ObjectId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_logic::deploy::ShardSessions;
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::packets::OkPacket;
use sprig_sql::lex::{self, LexOptions, TokenKind, ident_value};
use sprig_sql::rls::stmt::PolicyStmt;
use sprig_sql::rls::triggers::{CONTEXT_VAR, TriggerPolicy, TriggerSpec, drops};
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
/// not name, the tainted views and code among them, and the code pointed at
/// the policy views.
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

/// Write checks seen on every shard: (tenant, object, catalog version,
/// policy version). A regroup, split or move that lost a table's triggers
/// comes with a new catalog version, so the next write looks again.
type Verified = std::sync::Mutex<std::collections::HashSet<(u64, u64, u64, u64)>>;

fn verified() -> &'static Verified {
    static V: std::sync::OnceLock<Verified> = std::sync::OnceLock::new();
    V.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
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
                if deployed.is_ok() {
                    // Stored code over the table reads its policy view
                    // from now on, whoever calls it.
                    Box::pin(self.rls_wire_code()).await;
                }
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

    /// Deploys `object`'s write checks on every shard of its table (or
    /// drops them when security is off) and records the version.
    #[allow(clippy::too_many_lines)] // one step per check, in order
    pub(super) async fn deploy_checks(&mut self, object: ObjectId) -> Result<()> {
        let persona = self.persona;
        let own_cluster = crate::tenant::locator::engine_only_cluster();
        let (lex_opts, _) = self.lex_opts();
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
        let db = cat
            .databases
            .get(obj.db_id)
            .cloned()
            .ok_or_else(|| SprigError::internal("the policy's database is gone"))?;
        let user = ts
            .principal
            .user_id
            .ok_or_else(|| SprigError::internal("no user"))?;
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
        // An inheritable table's rows are layer rows: overrides and hide
        // markers are checked as updates and deletes.
        let layered = cat
            .ext
            .get::<sprig_inherit::InheritState>(sprig_inherit::MODULE)
            .is_some_and(|st| st.object(object).is_some());
        let template = ts.schema_of(Some(&db.name));
        let list: Vec<(String, ClusterId)> = template
            .clone()
            .map(|t| vec![(t, own_cluster.clone())])
            .ok_or_else(|| SprigError::internal("the table has no shard this gateway can find"))?;
        // Where a policy subquery's table lives: its database's schema.
        let table_schema = |d: &str, t: &str, here: &str| -> Option<String> {
            // The subtree view is the cluster's own.
            if d.eq_ignore_ascii_case(sprig_sql::rls::subtree::SYS_SCHEMA) {
                return Some(sprig_sql::rls::subtree::SYS_SCHEMA.to_owned());
            }
            let _ = (t, here);
            ts.schema_of(Some(d))
        };
        // Triggers and the policy view run as a user who reads and writes
        // the table itself: the changing user when it can.
        let definer_user = crate::tenant::rls::view_definer(&cat, object, user);
        let definer_account = sprig_auth::authz::backend::account(tenant, definer_user);
        let definer = format!("`{}`@`%`", definer_account.replace('`', "``"));
        let enforcement = crate::tenant::rls::enforcement(&svc, &cat, obj.db_id);
        let views = enforcement == "views";
        let policies: Vec<_> = state.policies_of(object).cloned().collect();
        let tp: Vec<TriggerPolicy<'_>> = policies
            .iter()
            .map(|p| TriggerPolicy {
                id: p.policy_id,
                restrictive: p.restrictive,
                commands: p.commands,
                using: p.using_expr.as_deref(),
                check: p.check_expr.as_deref(),
            })
            .collect();
        // The table's columns on each shard, invisible ones marked: the
        // views name them.
        let mut probe = super::logic_bound::CtlShards { list: list.clone() };
        let mut columns: HashMap<String, Vec<(String, bool)>> = HashMap::new();
        let mut hidden: Vec<String> = Vec::new();
        // A key-value namespace's element tables next to it, each
        // with its columns, per shard.
        let mut element_cols: HashMap<String, Vec<(String, Vec<(String, bool)>)>> = HashMap::new();
        let mut element_hidden: Vec<(String, Vec<String>)> = Vec::new();
        for (schema, _) in &list {
            let s = probe.session(schema).await?;
            let cols = table_columns(s, schema, &obj.name).await?;
            for (c, inv) in &cols {
                let l = c.to_lowercase();
                if *inv && !hidden.contains(&l) {
                    hidden.push(l);
                }
            }
            columns.insert(schema.clone(), cols);
            for e in sprig_sql::rls::triggers::kv_element_tables(&obj.name) {
                let ec = table_columns(s, schema, &e).await?;
                if ec.is_empty() {
                    continue;
                }
                let inv: Vec<String> = ec
                    .iter()
                    .filter(|(_, i)| *i)
                    .map(|(c, _)| c.to_lowercase())
                    .collect();
                match element_hidden.iter_mut().find(|(n, _)| *n == e) {
                    Some((_, h)) => {
                        for c in inv {
                            if !h.contains(&c) {
                                h.push(c);
                            }
                        }
                    }
                    None => element_hidden.push((e.clone(), inv)),
                }
                element_cols
                    .entry(schema.clone())
                    .or_default()
                    .push((e, ec));
            }
        }
        drop(probe);
        crate::tenant::rls::hidden_set(tenant.0, object.0, hidden);
        // Per shard: the views and the context function, then (after the
        // change topic's view) the triggers, whose label marks the
        // deployment's format: written last, a labelled trigger means
        // every other part was written before it.
        let mut plan: Vec<(String, Vec<String>, Vec<String>)> = Vec::new();
        for (schema, _) in &list {
            // `off`: the gateway's rewrite alone, nothing in MariaDB.
            if !sec.enabled || enforcement == "off" {
                let mut d = drops(schema, object.0);
                d.push(sprig_sql::rls::views::view_drop(
                    schema, &obj.name, object.0,
                ));
                d.push(sprig_sql::rls::views::hidden_view_drop(
                    schema, &obj.name, object.0,
                ));
                d.extend(element_view_drops(schema, &obj.name, object.0));
                plan.push((schema.clone(), d, Vec::new()));
                continue;
            }
            let here = schema.clone();
            let db_name = db.name.clone();
            let physical = |e: &str| -> Result<String> {
                sprig_sql::rls::expr::map_table_schemas(e, &lex_opts, &|d, t| {
                    table_schema(d.unwrap_or(&db_name), t, &here)
                })
            };
            let spec = TriggerSpec {
                schema,
                table: &obj.name,
                object: object.0,
                tenant: tenant.0,
                definer: &definer,
                policies: &tp,
                lex: lex_opts,
                physical: &physical,
            };
            let triggers = spec.statements_for(layered)?;
            let mut stmts = Vec::new();
            if views {
                // The context function, its caller's right to run it, then
                // the views.
                let v = spec.view_statements(
                    &definer,
                    columns.get(schema).map(Vec::as_slice).unwrap_or_default(),
                )?;
                stmts.push(v.function);
                stmts.push(format!(
                    "GRANT EXECUTE ON FUNCTION {}.{} TO '{}'@'%'",
                    sprig_sql::rls::quote(schema),
                    sprig_sql::rls::quote(sprig_sql::rls::views::CTX_FUNCTION),
                    definer_account
                ));
                stmts.extend(v.views);
                // The element tables' views, after the context
                // function.
                for (e, ec) in element_cols
                    .get(schema)
                    .map(Vec::as_slice)
                    .unwrap_or_default()
                {
                    stmts.extend(spec.element_view_statements(&definer, e, ec)?);
                }
            } else {
                stmts.push(sprig_sql::rls::views::view_drop(
                    schema, &obj.name, object.0,
                ));
                stmts.push(sprig_sql::rls::views::hidden_view_drop(
                    schema, &obj.name, object.0,
                ));
                stmts.extend(element_view_drops(schema, &obj.name, object.0));
            }
            plan.push((schema.clone(), stmts, triggers));
        }
        let _ = persona;
        let mut shards = super::logic_bound::CtlShards { list };
        // Policies with subtree functions read
        // `__sprig_sys.__sprig_subtree_v` in MariaDB; a view naming it can't
        // be created before it exists.
        let subtree = tp.iter().any(|p| {
            [p.using, p.check]
                .into_iter()
                .flatten()
                .any(|e| e.to_ascii_uppercase().contains("SPRIG_TENANT_"))
        });
        for (schema, stmts, _) in &plan {
            let s = shards.session(schema).await?;
            if subtree {
                for q in sprig_sql::rls::subtree::setup_sql() {
                    s.exec(&q).await?;
                }
            }
            // The trigger texts are unqualified (see `TriggerSpec`).
            s.exec(&format!("USE {}", sprig_sql::rls::quote(schema)))
                .await?;
            for q in stmts {
                s.exec(q).await?;
            }
        }
        // Back before the catalog change below (catalog before
        // `sprig_ctl`, never the other way round).
        let list = std::mem::take(&mut shards.list);
        drop(shards);
        let mut shards = super::logic_bound::CtlShards { list };
        for (schema, _, triggers) in &plan {
            if triggers.is_empty() {
                continue;
            }
            let s = shards.session(schema).await?;
            s.exec(&format!("USE {}", sprig_sql::rls::quote(schema)))
                .await?;
            for q in triggers {
                s.exec(q).await?;
            }
        }
        drop(shards);
        verified()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        crate::tenant::rls::elements_set(
            tenant.0,
            object.0,
            if views && sec.enabled {
                element_hidden
            } else {
                Vec::new()
            },
        );
        // Record the deployed version (another auth change).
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
        match r {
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
        }
    }

    /// Whether `object`'s triggers are on every shard of its table now
    /// (cached per catalog and policy version); redeploys them if not.
    ///
    /// # Errors
    /// The deployment's.
    #[allow(clippy::too_many_lines)] // one step per check, in order
    pub(super) async fn ensure_checks(&mut self, object: ObjectId) -> Result<()> {
        let own_cluster = crate::tenant::locator::engine_only_cluster();
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(());
        };
        let Some(cat) = ts.catalog().cloned() else {
            return Ok(());
        };
        let Some(sec) = RlsState::of(&cat).and_then(|s| s.security(object).copied()) else {
            return Ok(());
        };
        // An engine table, a MongoDB collection or a key-value namespace:
        // nothing in MariaDB to verify (see `deploy_checks`).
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
        let (Some(obj), Some(db)) = (
            cat.objects.get(object).cloned(),
            cat.objects
                .get(object)
                .and_then(|o| cat.databases.get(o.db_id))
                .cloned(),
        ) else {
            return Ok(());
        };
        let template = ts.schema_of(Some(&db.name));
        let list: Vec<(String, ClusterId)> = template
            .clone()
            .map(|t| vec![(t, own_cluster.clone())])
            .unwrap_or_default();
        // The shard list is in the key: a split or move needn't change the
        // catalog version, and the mover copies triggers but not views.
        // So is `rls.backend_enforcement`: a global value changes
        // without a catalog version, and every change applies at once.
        let enforcement = crate::tenant::rls::enforcement(ts.services(), &cat, obj.db_id);
        let shards_hash = {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            list.iter()
                .map(|(s, c)| (s, c.to_string()))
                .collect::<Vec<_>>()
                .hash(&mut h);
            enforcement.hash(&mut h);
            h.finish()
        };
        let key = (
            ts.tenant.0,
            object.0,
            cat.version ^ shards_hash,
            sec.changed_version,
        );
        if verified()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&key)
        {
            return Ok(());
        }
        let names = sprig_sql::rls::triggers::names(object.0);
        let views = enforcement == "views" && sec.enabled;
        let triggers = enforcement != "off" && sec.enabled;
        let view = sprig_sql::rls::views::view_name(&obj.name, object.0);
        let hview = sprig_sql::rls::views::hidden_view_name(&obj.name, object.0);
        // A key-value namespace's element tables and their views.
        let element_tables = sprig_sql::rls::triggers::kv_element_tables(&obj.name);
        let element_views: Vec<(String, String)> = element_tables
            .iter()
            .map(|e| {
                (
                    sprig_sql::rls::views::view_name(e, object.0),
                    sprig_sql::rls::views::hidden_view_name(e, object.0),
                )
            })
            .collect();
        let mut element_hidden: Vec<(String, Vec<String>)> = Vec::new();
        let mut hidden: Vec<String> = Vec::new();
        // An inheritable table's views must let the layers of merged views
        // through (the context's "m"): views from before that term are
        // stale.
        let inheritable = cat
            .ext
            .get::<sprig_inherit::InheritState>(sprig_inherit::MODULE)
            .is_some_and(|st| st.object(object).is_some());
        let mut shards = super::logic_bound::CtlShards { list: list.clone() };
        let mut complete = !list.is_empty();
        for (schema, _) in &list {
            let s = shards.session(schema).await?;
            let q = |x: &str| sprig_sql::rls::sql_string(x, false);
            // The triggers, and (views) the views' columns against the
            // table's: a column added, dropped or renamed since makes a view
            // stale (the first names the visible columns, the second
            // all of them, and exists only when some are invisible).
            let cols = |name: &str, filter: &str| {
                format!(
                    "(SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION SEPARATOR '\\n') \
                     FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {s} AND TABLE_NAME = {}{filter})",
                    q(name),
                    s = q(schema),
                )
            };
            // Then, per element table: its visible, all and
            // invisible columns, and its two views' columns.
            let mut extra = String::new();
            for (e, (ev, ehv)) in element_tables.iter().zip(&element_views) {
                for c in [
                    cols(e, " AND EXTRA NOT LIKE '%INVISIBLE%'"),
                    cols(e, ""),
                    cols(e, " AND EXTRA LIKE '%INVISIBLE%'"),
                    cols(ev, ""),
                    cols(ehv, ""),
                ] {
                    extra.push_str(", ");
                    extra.push_str(&c);
                }
            }
            // Then whether the insert trigger checks layer rows by their
            // state, and last whether the visible-columns view has
            // the merged-layer term.
            extra.push_str(&format!(
                ", (SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = {s} \
                 AND TRIGGER_NAME = {} AND ACTION_STATEMENT LIKE '%`\\_sprig\\_state`%')",
                q(&names[0]),
                s = q(schema),
            ));
            extra.push_str(&format!(
                ", (SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_SCHEMA = {s} AND \
                 TABLE_NAME = {} AND VIEW_DEFINITION LIKE {})",
                q(&view),
                q(&format!(
                    "%'$.{}'%",
                    sprig_sql::rls::triggers::MERGED_LAYERS_KEY
                )),
                s = q(schema),
            ));
            // Then how many triggers carry this build's format label: a
            // deployment of an older format is redeployed whole.
            extra.push_str(&format!(
                ", (SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = {s} \
                 AND TRIGGER_NAME IN ({}, {}, {}) AND ACTION_STATEMENT LIKE {})",
                q(&names[0]),
                q(&names[1]),
                q(&names[2]),
                q(&format!(
                    "%{}:%",
                    sprig_sql::rls::triggers::format_label().replace('_', "\\_")
                )),
                s = q(schema),
            ));
            let rows = s
                .rows(&format!(
                    "SELECT (SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = {s} \
                     AND TRIGGER_NAME IN ({}, {}, {})), {}, {}, {}, {}, {}{extra}",
                    q(&names[0]),
                    q(&names[1]),
                    q(&names[2]),
                    cols(&obj.name, " AND EXTRA NOT LIKE '%INVISIBLE%'"),
                    cols(&obj.name, ""),
                    cols(&obj.name, " AND EXTRA LIKE '%INVISIBLE%'"),
                    cols(&view, ""),
                    cols(&hview, ""),
                    s = q(schema),
                ))
                .await?;
            let cell = |i: usize| -> Option<String> {
                rows.first().and_then(|r| r.get(i).cloned().flatten())
            };
            let count = cell(0).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
            let triggers_ok = if triggers {
                count == 3
            } else {
                count == 0 || !sec.enabled
            };
            let (visible, all, invisible) = (cell(1), cell(2), cell(3));
            for c in invisible.iter().flat_map(|v| v.split('\n')) {
                let l = c.to_lowercase();
                if !hidden.contains(&l) {
                    hidden.push(l);
                }
            }
            let views_ok = if views {
                visible.is_some()
                    && cell(4) == visible
                    && if invisible.is_some() {
                        cell(5) == all
                    } else {
                        cell(5).is_none()
                    }
            } else {
                // Views off: views left from before must go.
                cell(4).is_none() && cell(5).is_none()
            };
            // An element table here has its views when the key table
            // does; views of element tables that aren't here must go.
            let mut elements_ok = true;
            for (j, e) in element_tables.iter().enumerate() {
                let b = 6 + j * 5;
                let (ev, eall, einv) = (cell(b), cell(b + 1), cell(b + 2));
                let (vv, hv) = (cell(b + 3), cell(b + 4));
                let ok = if views && ev.is_some() {
                    vv == ev
                        && if einv.is_some() {
                            hv == eall
                        } else {
                            hv.is_none()
                        }
                } else {
                    vv.is_none() && hv.is_none()
                };
                elements_ok &= ok;
                if views && ev.is_some() {
                    let inv: Vec<String> = einv
                        .iter()
                        .flat_map(|v| v.split('\n'))
                        .map(str::to_lowercase)
                        .collect();
                    match element_hidden.iter_mut().find(|(n, _)| n == e) {
                        Some((_, h)) => {
                            for c in inv {
                                if !h.contains(&c) {
                                    h.push(c);
                                }
                            }
                        }
                        None => element_hidden.push((e.clone(), inv)),
                    }
                }
            }
            let layer_checks = cell(6 + element_tables.len() * 5)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let merged_term = cell(7 + element_tables.len() * 5)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let formatted = cell(8 + element_tables.len() * 5)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            // Triggers made by older builds check an override as an insert,
            // or render the policies in an older format.
            let triggers_ok =
                triggers_ok && (!triggers || (inheritable == (layer_checks > 0) && formatted == 3));
            let views_ok = views_ok && elements_ok && (!views || !inheritable || merged_term > 0);
            if !triggers_ok || !views_ok {
                complete = false;
                break;
            }
        }
        // Stale policy views: a regroup, split or move left the table
        // in other schemas of these clusters; views of it elsewhere read
        // nothing valid and hold grants, so they go.
        let mut clusters: Vec<&str> = Vec::new();
        for (schema, c) in &list {
            if clusters.iter().any(|x| *x == c.as_str()) {
                continue;
            }
            clusters.push(c.as_str());
            let s = shards.session(schema).await?;
            let q = |x: &str| sprig_sql::rls::sql_string(x, false);
            let mut names_in = format!("{}, {}", q(&view), q(&hview));
            for (ev, ehv) in &element_views {
                names_in.push_str(&format!(", {}, {}", q(ev), q(ehv)));
            }
            let stale = s
                .rows(&format!(
                    "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.VIEWS \
                     WHERE TABLE_SCHEMA LIKE {} AND TABLE_NAME IN ({names_in})",
                    q(&format!("t{}\\_d{}\\_%", ts.tenant.0, obj.db_id.0)),
                ))
                .await?;
            for r in stale {
                let (Some(sch), Some(name)) =
                    (r.first().cloned().flatten(), r.get(1).cloned().flatten())
                else {
                    continue;
                };
                if list.iter().any(|(x, _)| *x == sch) {
                    continue;
                }
                tracing::info!(object = object.0, schema = %sch, view = %name, "stale row-level security policy view dropped");
                s.exec(&format!(
                    "DROP VIEW IF EXISTS {}.{}",
                    sprig_sql::rls::quote(&sch),
                    sprig_sql::rls::quote(&name)
                ))
                .await?;
            }
        }
        drop(shards);
        crate::tenant::rls::hidden_set(ts.tenant.0, object.0, hidden);
        if complete {
            crate::tenant::rls::elements_set(ts.tenant.0, object.0, element_hidden);
        }
        if !complete {
            tracing::info!(
                object = object.0,
                "row-level security checks missing on a shard: redeploying"
            );
            Box::pin(self.deploy_checks(object)).await?;
            return Ok(());
        }
        verified()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key);
        Ok(())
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
    /// stored code over them that aren't pointed at the policy views (also
    /// returned on their own), and the code pointed at the policy views.
    /// Pointing fixable code is done here, as for any statement.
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
        let mut tainted = crate::tenant::rls::tainted(ts, cat, &names).await?;
        // Under policy views, views and stored code reading protected
        // tables read the views instead, and then apply the session's
        // policies in MariaDB; dynamic SQL stays refused.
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
        if !fixable.is_empty() {
            let pointed = Box::pin(self.repoint(cat, &fixable)).await;
            tainted.without(&pointed);
        }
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
        if let Some(bs) = self.sv_mut()
            && bs.rls_views.is_some()
        {
            bs.rls_views = None;
        }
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
        // Policy views: the bound tables' views replace them in
        // every statement sent, internal exempt sessions included (their
        // context's bypass lets the view show every row).
        let swap = crate::tenant::rls::view_swap(ts, &cat, &rls);
        {
            let bs = self.sv_init(cx);
            bs.user_vars
                .insert(CONTEXT_VAR.to_owned(), VarValue::Text(context.into_bytes()));
            bs.rls_views.clone_from(&swap);
        }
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
                if (named && !viewed) || dynamic {
                    return Err(unsupported(
                        "stored code reading a protected table, or running dynamic SQL, for a \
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
            let inj = match inject(src, lex_opts, &r) {
                Ok(i) => i,
                // Say why stored code over a protected table is refused when
                // pointing it at the policy views failed.
                Err(e) => return Err(with_repoint_reason(e, ts.tenant.0, &tainted)),
            };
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
        // Reads through policy views: each view must be on every shard
        // and match the table's columns (checked once per catalog
        // version).
        // Every bound table is checked (once per version and
        // `rls.backend_enforcement` value), so views appear or go as the
        // setting changes, whether the session reads them or not.
        let _ = &swap;
        if !needs_checks {
            let viewed: Vec<ObjectId> = covered
                .iter()
                .filter(|o| rls.tables.get(o).is_some_and(|x| x.checks_deployed))
                .copied()
                .collect();
            for o in viewed {
                if let Err(e) = Box::pin(self.ensure_checks(o)).await {
                    tracing::warn!(error = %e, "row-level security policy view not verified");
                }
            }
            // A table found without a view since: read it directly.
            let now = self
                .tenant
                .as_deref()
                .and_then(|ts| crate::tenant::rls::view_swap(ts, &cat, &rls));
            if let Some(bs) = self.sv_mut() {
                bs.rls_views = now;
            }
        }
        if needs_checks {
            let bound: Vec<ObjectId> = covered
                .iter()
                .filter(|o| rls.tables.contains_key(o) && !stale.contains(o))
                .copied()
                .collect();
            for o in bound {
                if let Err(e) = Box::pin(self.ensure_checks(o)).await {
                    tracing::warn!(error = %e, "row-level security write checks not verified");
                    return Err(unsupported(
                        "writing a protected table whose MariaDB checks can't be verified",
                    ));
                }
            }
        }
        if needs_checks {
            // The checks may have found invisible columns: the
            // swap reads the all-columns view for statements naming them.
            let now = self
                .tenant
                .as_deref()
                .and_then(|ts| crate::tenant::rls::view_swap(ts, &cat, &rls));
            if let Some(bs) = self.sv_mut() {
                bs.rls_views = now;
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

/// `DROP VIEW IF EXISTS` for the policy views of key table `table`'s
/// key-value element tables in `schema`.
fn element_view_drops(schema: &str, table: &str, object: u64) -> Vec<String> {
    sprig_sql::rls::triggers::kv_element_tables(table)
        .iter()
        .flat_map(|e| {
            [
                sprig_sql::rls::views::view_drop(schema, e, object),
                sprig_sql::rls::views::hidden_view_drop(schema, e, object),
            ]
        })
        .collect()
}

/// Table `table`'s columns in `schema`, in order, `true` for invisible
/// ones (what the policy views name).
async fn table_columns(
    s: &mut (dyn sprig_logic::deploy::Session + 'static),
    schema: &str,
    table: &str,
) -> Result<Vec<(String, bool)>> {
    let rows = s
        .rows(&format!(
            "SELECT COLUMN_NAME, EXTRA LIKE '%INVISIBLE%' FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
            sprig_sql::rls::sql_string(schema, false),
            sprig_sql::rls::sql_string(table, false),
        ))
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|r| {
            let name = r.first().cloned().flatten()?;
            let inv = r.get(1).cloned().flatten().is_some_and(|v| v == "1");
            Some((name, inv))
        })
        .collect())
}

/// Code already pointed at the policy views: (tenant, object, schema
/// version, protected set).
type Repointed = std::sync::Mutex<std::collections::HashSet<(u64, u64, u64, u64)>>;

/// Why pointing stored code at the policy views last failed, by (tenant,
/// lower-case name).
fn repoint_errors() -> &'static std::sync::Mutex<HashMap<(u64, String), String>> {
    static R: std::sync::OnceLock<std::sync::Mutex<HashMap<(u64, String), String>>> =
        std::sync::OnceLock::new();
    R.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// `e` (a refusal of stored code over a protected table) with the reason
/// the code wasn't pointed at the policy views, when one is known.
fn with_repoint_reason(
    e: SprigError,
    tenant: u64,
    tainted: &std::collections::HashSet<String>,
) -> SprigError {
    if e.code() != Some(SprigCode::RlsUnsupported) || tainted.is_empty() {
        return e;
    }
    let reasons: Vec<String> = {
        let m = repoint_errors()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tainted
            .iter()
            .filter_map(|n| m.get(&(tenant, n.clone())).map(|r| format!("{n}: {r}")))
            .collect()
    };
    if reasons.is_empty() {
        return e;
    }
    SprigError::new(
        SprigCode::RlsUnsupported,
        format!(
            "{} (stored code wasn't pointed at the policy views: {})",
            e.message,
            reasons.join("; ")
        ),
    )
}

fn repointed() -> &'static Repointed {
    static R: std::sync::OnceLock<Repointed> = std::sync::OnceLock::new();
    R.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
}

/// `CREATE ...` as `CREATE OR REPLACE ...`.
fn or_replace(text: &str) -> Option<String> {
    let t = text.trim_start();
    t.get(..6).filter(|h| h.eq_ignore_ascii_case("CREATE"))?;
    let after = &t[6..];
    if after
        .trim_start()
        .to_ascii_uppercase()
        .starts_with("OR REPLACE")
    {
        return Some(t.to_owned());
    }
    Some(format!("CREATE OR REPLACE{after}"))
}

impl PassSession {
    /// Points `code` at the policy views on every shard schema holding it:
    /// `SHOW CREATE`, [`sprig_sql::rls::views::swap`], `CREATE OR REPLACE`
    /// as `sprig_ctl`, keeping definer, `sql_mode` and character
    /// set. The objects that read no protected table unfiltered now.
    pub(super) async fn repoint(
        &mut self,
        cat: &Arc<sprig_catalog::TenantCatalog>,
        code: &[crate::tenant::rls::TaintedCode],
    ) -> std::collections::HashSet<ObjectId> {
        use std::hash::{Hash, Hasher};
        let mut safe = std::collections::HashSet::new();
        let own_cluster = crate::tenant::locator::engine_only_cluster();
        let Some(state) = RlsState::of(cat) else {
            return safe;
        };
        // Which key-value element tables have policy views is known
        // after a check of each protected table's shards on this gateway
        // (the key-value layer's SQL views read element tables).
        let unknown: Vec<ObjectId> = match self.tenant.as_deref() {
            Some(ts) => state
                .rows()
                .security
                .iter()
                .filter(|x| x.enabled && x.checks_version > 0)
                .filter(|x| crate::tenant::rls::views_on(ts.services(), cat, x.object_id))
                .filter(|x| crate::tenant::rls::elements_of(ts.tenant.0, x.object_id.0).is_none())
                .map(|x| x.object_id)
                .collect(),
            None => return safe,
        };
        for o in unknown {
            if let Err(e) = Box::pin(self.ensure_checks(o)).await {
                tracing::warn!(object = o.0, error = %e, "row-level security policy view not verified");
            }
        }
        let Some(ts) = self.tenant.as_deref() else {
            return safe;
        };
        let svc = Arc::clone(ts.services());
        let tenant = ts.tenant.0;
        // Protected tables: (db, lower name) → view, or no view yet.
        let mut views: HashMap<(u32, String), String> = HashMap::new();
        let mut no_view: std::collections::HashSet<(u32, String)> =
            std::collections::HashSet::new();
        let mut hidden: HashMap<String, (String, Vec<String>)> = HashMap::new();
        for sec in state.rows().security.iter().filter(|x| x.enabled) {
            let Some(o) = cat.objects.get(sec.object_id) else {
                continue;
            };
            let k = (o.db_id.0, o.name.to_lowercase());
            if sec.checks_version > 0 && crate::tenant::rls::views_on(&svc, cat, sec.object_id) {
                let view = sprig_sql::rls::views::view_name(&o.name, sec.object_id.0);
                if let Some(cols) = crate::tenant::rls::hidden_of(tenant, sec.object_id.0) {
                    hidden.insert(
                        view.clone(),
                        (
                            sprig_sql::rls::views::hidden_view_name(&o.name, sec.object_id.0),
                            cols.to_vec(),
                        ),
                    );
                }
                views.insert(k, view);
                for (e, cols) in crate::tenant::rls::elements_of(tenant, sec.object_id.0)
                    .iter()
                    .flat_map(|x| x.iter())
                {
                    let ev = sprig_sql::rls::views::view_name(e, sec.object_id.0);
                    if !cols.is_empty() {
                        hidden.insert(
                            ev.clone(),
                            (
                                sprig_sql::rls::views::hidden_view_name(e, sec.object_id.0),
                                cols.clone(),
                            ),
                        );
                    }
                    views.insert((o.db_id.0, e.to_lowercase()), ev);
                }
            } else {
                no_view.insert(k);
            }
        }
        let set_hash = {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            let mut v: Vec<_> = views.keys().collect();
            v.sort();
            v.hash(&mut h);
            let mut n: Vec<_> = no_view.iter().collect();
            n.sort();
            n.hash(&mut h);
            let mut x: Vec<_> = hidden.iter().collect();
            x.sort();
            x.hash(&mut h);
            h.finish()
        };
        let db_of = |schema: &str| -> Option<u32> {
            let rest = schema.strip_prefix(&format!("t{tenant}_d"))?;
            let end = rest.find('_')?;
            rest[..end].parse().ok()
        };
        for c in code {
            let key = (tenant, c.object.0, c.schema_version, set_hash);
            if repointed()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(&key)
            {
                safe.insert(c.object);
                continue;
            }
            let Some(db) = cat.databases.get(c.db) else {
                continue;
            };
            let template = ts.schema_of(Some(&db.name));
            let list: Vec<(String, ClusterId)> = template
                .clone()
                .map(|t| vec![(t, own_cluster.clone())])
                .unwrap_or_default();
            let mut shards = super::logic_bound::CtlShards { list: list.clone() };
            let mut ok = !list.is_empty();
            for (schema, _) in &list {
                let r = repoint_one(
                    &mut shards,
                    schema,
                    c,
                    &CodeViews {
                        views: &views,
                        hidden: &hidden,
                        no_view: &no_view,
                    },
                    &db_of,
                    tenant,
                )
                .await;
                if let Err(e) = r {
                    tracing::warn!(object = c.object.0, %schema, error = %e, "stored code not pointed at the policy views: refused to bound sessions");
                    repoint_errors()
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert((tenant, c.name.to_lowercase()), format!("{schema}: {e}"));
                    ok = false;
                    break;
                }
            }
            if ok {
                repointed()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(key);
                safe.insert(c.object);
            }
        }
        safe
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
                if let Err(e) = Box::pin(self.ensure_checks(o)).await {
                    tracing::warn!(object = o.0, error = %e, "row-level security checks not verified");
                    failed = Some(e);
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Points the tenant's stored code over tables with policy views at
    /// those views now, after stored code was created or a table's
    /// policies changed: a definer routine a bound user creates otherwise
    /// waits for a bound session's statement, and other callers get 1142
    /// meanwhile (the definer's account can't read the table itself). A
    /// failure is logged; the code then stays refused to bound sessions.
    pub(super) async fn rls_wire_code(&mut self) {
        let Some(ts) = self.tenant.as_deref_mut() else {
            return;
        };
        let Ok(cat) = ts.refresh().await else {
            return;
        };
        let Some(state) = RlsState::of(&cat).filter(|s| s.any_enabled()) else {
            return;
        };
        let svc = Arc::clone(ts.services());
        let names: Vec<String> = state
            .rows()
            .security
            .iter()
            .filter(|s| {
                s.enabled
                    && s.checks_version > 0
                    && crate::tenant::rls::views_on(&svc, &cat, s.object_id)
            })
            .filter_map(|s| cat.objects.get(s.object_id))
            .map(|o| o.name.to_lowercase())
            .collect();
        if names.is_empty() {
            return;
        }
        let tainted = match crate::tenant::rls::tainted(ts, &cat, &names).await {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = %e, "stored code over protected tables not read");
                return;
            }
        };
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
                    && crate::tenant::rls::enforcement(&svc, &cat, c.db) == "views"
            })
            .cloned()
            .collect();
        if !fixable.is_empty() {
            let _ = Box::pin(self.repoint(&cat, &fixable)).await;
        }
    }
}

/// The policy views stored code reads instead of protected tables.
struct CodeViews<'a> {
    /// (db, lower-case table) → its policy view.
    views: &'a HashMap<(u32, String), String>,
    /// Policy view → all-columns view and invisible columns.
    hidden: &'a HashMap<String, (String, Vec<String>)>,
    /// Protected tables without a view yet.
    no_view: &'a std::collections::HashSet<(u32, String)>,
}

struct CodeLookup<'a> {
    v: &'a CodeViews<'a>,
    schema: &'a str,
    db_of: &'a (dyn Fn(&str) -> Option<u32> + Sync),
    missing: std::cell::Cell<bool>,
}

impl sprig_sql::rls::views::Lookup for CodeLookup<'_> {
    fn view(&self, sch: Option<&str>, t: &str) -> Option<String> {
        let db = (self.db_of)(sch.unwrap_or(self.schema))?;
        let k = (db, t.to_lowercase());
        if self.v.no_view.contains(&k) {
            self.missing.set(true);
        }
        self.v.views.get(&k).cloned()
    }

    fn hidden(&self, view: &str) -> Option<(String, Vec<String>)> {
        self.v.hidden.get(view).cloned()
    }
}

/// [`sprig_sql::rls::views::swap`] of stored code in `schema`; 39366 if it
/// names a protected table that has no policy view yet.
fn swap_code(
    text: &str,
    lex: LexOptions,
    schema: &str,
    v: &CodeViews<'_>,
    db_of: &(dyn Fn(&str) -> Option<u32> + Sync),
) -> Result<Option<String>> {
    let lookup = CodeLookup {
        v,
        schema,
        db_of,
        missing: std::cell::Cell::new(false),
    };
    let new = sprig_sql::rls::views::swap(text, &lex, &lookup, &std::collections::HashSet::new())?;
    if lookup.missing.get() {
        return Err(unsupported(
            "stored code over a protected table without its policy view",
        ));
    }
    Ok(new)
}

async fn repoint_one(
    shards: &mut super::logic_bound::CtlShards,
    schema: &str,
    c: &crate::tenant::rls::TaintedCode,
    v: &CodeViews<'_>,
    db_of: &(dyn Fn(&str) -> Option<u32> + Sync),
    tenant: u64,
) -> Result<()> {
    let (kind, col, mode_col, cs_col, coll_col) = match c.kind {
        ObjectKind::View => ("VIEW", 1, None, 2, 3),
        ObjectKind::Procedure => ("PROCEDURE", 2, Some(1), 3, 4),
        ObjectKind::Function => ("FUNCTION", 2, Some(1), 3, 4),
        ObjectKind::Trigger => ("TRIGGER", 2, Some(1), 3, 4),
        _ => {
            return Err(unsupported(
                "this kind of stored code over a protected table",
            ));
        }
    };
    let q = sprig_sql::rls::quote;
    let s = shards.session(schema).await?;
    let rows = match s
        .rows(&format!("SHOW CREATE {kind} {}.{}", q(schema), q(&c.name)))
        .await
    {
        Ok(r) => r,
        // Not in this schema (code lives where it was created).
        Err(e) if matches!(e.protocol().mysql_errno, 1146 | 1305 | 1360 | 1347 | 1049) => {
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    let Some(row) = rows.first() else {
        return Ok(());
    };
    let cell = |i: usize| row.get(i).cloned().flatten();
    let text = cell(col).ok_or_else(|| unsupported("stored code without its text"))?;
    let mode = mode_col.and_then(cell).unwrap_or_default();
    let up = mode.to_ascii_uppercase();
    let lex = LexOptions {
        ansi_quotes: up.contains("ANSI_QUOTES"),
        no_backslash_escapes: up.contains("NO_BACKSLASH_ESCAPES"),
        ..LexOptions::mariadb()
    };
    // A definer routine is wrapped to run under its definer's
    // policies; its text as written is the starting point every time.
    let base = sprig_sql::rls::definer::unwrap(&text);
    let swapped = swap_code(&base, lex, schema, v, db_of)?;
    let new = if matches!(c.kind, ObjectKind::Procedure | ObjectKind::Function) {
        let from = swapped.as_deref().unwrap_or(&base);
        match sprig_sql::rls::definer::wrap(from, &lex)? {
            Some(w) => {
                crate::tenant::rls::definer_note(tenant, &w.account);
                Some(w.text)
            }
            None => swapped,
        }
    } else {
        swapped
    };
    let Some(new) = new.filter(|n| *n != text) else {
        return Ok(());
    };
    let new = or_replace(&new).ok_or_else(|| unsupported("stored code text"))?;
    let cs = cell(cs_col).unwrap_or_else(|| "utf8mb4".into());
    let collation = cell(coll_col);
    let names = match collation {
        Some(c) => format!("SET NAMES {cs} COLLATE {c}"),
        None => format!("SET NAMES {cs}"),
    };
    s.exec(&names).await?;
    if mode_col.is_some() {
        s.exec(&format!(
            "SET SESSION sql_mode = {}",
            sprig_sql::rls::sql_string(&mode, false)
        ))
        .await?;
    }
    s.exec(&format!("USE {}", q(schema))).await?;
    let r = s.exec(&new).await;
    let _ = s.exec("SET SESSION sql_mode = DEFAULT").await;
    let _ = s.exec("SET NAMES utf8mb4").await;
    r?;
    tracing::info!(object = c.object.0, %schema, kind, "stored code pointed at the policy views");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(s: &str) -> Class {
        class(&words(s.as_bytes(), &LexOptions::mariadb()))
    }

    #[test]
    fn stored_code_is_recreated_in_place() {
        assert_eq!(
            or_replace("CREATE DEFINER=`t1_u2`@`%` PROCEDURE p() SELECT 1").as_deref(),
            Some("CREATE OR REPLACE DEFINER=`t1_u2`@`%` PROCEDURE p() SELECT 1")
        );
        assert_eq!(
            or_replace("create or replace view v as select 1").as_deref(),
            Some("create or replace view v as select 1")
        );
        assert_eq!(or_replace("SELECT 1"), None);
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
