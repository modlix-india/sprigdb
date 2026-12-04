//! Authorization in the gateway: privilege checks on every tenant
//! statement and the account statements.
//!
//! **Checks.** Each session compiles its privileges from the snapshot it
//! reads ([`AuthzState`] in the catalog cache) and compiles again when the
//! snapshot's auth or catalog version, or its active roles, change. Every
//! gateway's cache reloads a tenant when its directory entry's auth version
//! moves (the watch settings changes use), so a `REVOKE` holds from the
//! next statement on every gateway once its cache has the version. A
//! statement is checked before it is forwarded:
//!
//! | Statement | Check | Refused with |
//! |---|---|---|
//! | `SELECT`, `INSERT`, `REPLACE`, `UPDATE`, `DELETE` | each relation ([`sprig_sql::access`]) | 1142 |
//! | DDL | `CREATE` on the database, the action on the object | 1142, 1044 (databases) |
//! | `CALL` | `EXECUTE` on the procedure | 1370 |
//! | `USE` | any privilege in the database | 1044 |
//! | `SHOW DATABASES` | rows filtered to reachable databases | |
//!
//! The per-user MariaDB accounts and their grant reconciliation are gone
//! with MariaDB (SE1215).
//!
//! **Engines.** Every decision goes through the tenant's authorization
//! engine (`auth.authorizer`, [`sprig_auth::authz::Authorizer`]): a
//! session picks it up when it first compiles and keeps it. An engine this
//! build doesn't know allows nothing.
//!
//! **Dropped objects.** A `DROP` of tables, views, routines or a database
//! hands what it dropped, with `auth.grants_on_drop` resolved at each
//! object's database, to the engine ([`objects_dropped`]), then waits for
//! the change like an account statement does.
//!
//! **Renamed tables.** Before a `RENAME TABLE` or `ALTER TABLE ... RENAME`
//! runs, the tables it moves go to the engine ([`objects_renamed`]): their
//! grants stay with their old names, as MySQL's do.
//!
//! **Migration.** A tenant whose catalog predates the `authz` module is
//! migrated by the first session that reads it (every existing user keeps
//! `ALL` and `SPRIG_TENANT_ADMIN`; see `sprig_auth::authz::store`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_auth::authz::account_sql::{
    self, AccountCtx, Outcome, db_denied, routine_denied, table_denied,
};
use sprig_auth::authz::authorizer::{
    self as engines, Dropped, Renamed, SettingsDenied, SettingsOp, Subject, row_filter_unsupported,
    row_policy_ddl_refused,
};
use sprig_auth::authz::settings::{
    ACTIVATE_ALL_ROLES_ON_LOGIN, AUTHORIZER, GRANTS_ON_DROP, UNSAFE_PRIVILEGE_ACTION,
};
use sprig_auth::authz::stmt::AccountStmt;
use sprig_auth::authz::{
    Action, ActionSet, Authorizer, AuthzState, CompiledPrivileges, ObjectType, SessionGrants,
    Target,
};
use sprig_catalog::ddl::{database_key, object_key};
use sprig_catalog::store::{DbState, Namespace, ObjectKind, ObjectState};
use sprig_catalog::{Freshness, TenantCatalog};
use sprig_common::ids::{DbId, RoleId, TenantId};
use sprig_common::{Result, SprigError};
use sprig_proto_mysql::Persona;
use sprig_sql::access::{self, Need};
use sprig_sql::lex::LexOptions;
use sprig_sql::names::{LocalAnswer, StmtKind, StmtPlan, SystemSchema, UseTarget};

use super::TenantServices;
use super::session::TenantSession;

/// A compiled set and what it was compiled at: auth and catalog
/// versions, active roles.
type Compiled = (u64, u64, Vec<RoleId>, Arc<dyn SessionGrants>);

/// The engine `auth.authorizer` names for `cat`'s tenant; `None` for a
/// name this build doesn't know (logged; such a tenant gets nothing).
fn engine_for(svc: &TenantServices, cat: &TenantCatalog) -> Option<Arc<dyn Authorizer>> {
    let name = svc
        .settings
        .get(&AUTHORIZER, &cat.setting_ctx(&svc.dc), Some(&cat.settings));
    let e = engines::by_name(&name);
    if e.is_none() {
        tracing::error!(tenant = %cat.tenant, authorizer = %name, "unknown authorization engine: the tenant's sessions are refused everything");
    }
    e
}

/// The process-wide half: which tenants' `auth` and `authz` modules this
/// process brought to their newest formats.
#[derive(Debug, Default)]
pub struct AuthzServices {
    migrating: Mutex<HashSet<TenantId>>,
    /// Tenants whose `auth` and `authz` modules this process found (or
    /// brought) at their newest formats (a catalog left at an older `auth`
    /// format refused `CREATE USER` with 1265, its `verifiers.mechanism`
    /// lacking `scram_sha_512`).
    current: Mutex<HashSet<TenantId>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl AuthzServices {
    /// Migrates `cat`'s tenant to the newest `auth` and `authz` formats if
    /// it predates them (once per process and tenant at a time; a failure
    /// is logged and retried by a later session).
    pub async fn ensure(&self, svc: &TenantServices, cat: &TenantCatalog) {
        // Format 2 too (WATCH where SELECT was granted): an upgraded
        // tenant's watchers keep watching.
        // The `auth` module too, once per process and tenant: nothing else
        // brings an existing tenant's `auth` tables to their newest format
        // (only the paths that need formats 4 and 5 did), and `CREATE
        // USER` writes a `scram_sha_512` verifier that format 3 allows.
        let migrated = AuthzState::of(cat).is_some_and(AuthzState::is_current)
            && lock(&self.current).contains(&cat.tenant);
        if migrated || !lock(&self.migrating).insert(cat.tenant) {
            return;
        }
        let r = sprig_auth::authz::migrate(&svc.auth, cat.tenant).await;
        match r {
            Ok(0) => {
                lock(&self.current).insert(cat.tenant);
            }
            Ok(v) => {
                lock(&self.current).insert(cat.tenant);
                tracing::info!(tenant = %cat.tenant, auth_version = v, "auth and authz modules migrated to their newest formats");
            }
            Err(e) => {
                tracing::warn!(tenant = %cat.tenant, error = %e, "authz migration failed; retried later");
            }
        }
        lock(&self.migrating).remove(&cat.tenant);
    }
}

/// One session's authorization state.
#[derive(Debug, Default)]
pub struct SessionAuthz {
    /// The active roles; `None` until the first compile (then the default
    /// roles, or all with `auth.activate_all_roles_on_login`).
    active: Mutex<Option<Vec<RoleId>>>,
    compiled: Mutex<Option<Compiled>>,
    /// The engine, from the first compile on (`None` before, and for an
    /// unknown `auth.authorizer`).
    engine: std::sync::OnceLock<Option<Arc<dyn Authorizer>>>,
    /// The token roles at an auth version: what the role mappings of the
    /// session's token give it ([`token_roles`]).
    token: Mutex<Option<(u64, Vec<RoleId>)>>,
}

impl SessionAuthz {
    /// Forgets the compiled set (after `SET ROLE`).
    pub fn invalidate(&self) {
        *lock(&self.compiled) = None;
    }

    /// Sets the active roles (`SET ROLE`).
    pub fn set_active(&self, roles: Vec<RoleId>) {
        *lock(&self.active) = Some(roles);
        self.invalidate();
    }

    /// The active roles (empty before the first compile).
    #[must_use]
    pub fn active(&self) -> Vec<RoleId> {
        lock(&self.active).clone().unwrap_or_default()
    }

    /// Forgets the token roles (the session's claims changed).
    pub fn forget_token_roles(&self) {
        *lock(&self.token) = None;
        self.invalidate();
    }
}

/// The session's token roles at `cat`: the role mappings of its verified
/// token's issuer, evaluated on its claims at each auth version, as roles
/// the tenant defines. Empty without a token.
#[must_use]
pub fn token_roles(ts: &TenantSession, cat: &TenantCatalog) -> Vec<RoleId> {
    let Some(claims) = ts.rls.claims.as_deref() else {
        return Vec::new();
    };
    let mut t = lock(&ts.authz.token);
    if let Some((v, roles)) = &*t
        && *v == cat.auth_version
    {
        return roles.clone();
    }
    let roles = sprig_auth::oidc::roles::session_roles(cat, claims);
    *t = Some((cat.auth_version, roles.clone()));
    roles
}

/// `CURRENT_ROLE()` for the session: the active roles, as MySQL 8.4 prints
/// them (`` `r1`@`%`,`r2`@`%` ``, or `NONE`) or as MariaDB does (the role's
/// name, or `NULL`: `None`). The backend's own answer would be the per-user
/// account's, which never has a role.
#[must_use]
pub fn current_role(ts: &TenantSession, persona: Persona) -> Option<String> {
    let cat = ts.catalog()?;
    let _ = privileges(ts, cat); // the login's default roles, once
    let state = AuthzState::of(cat)?;
    let mut names: Vec<(String, String)> = ts
        .authz
        .active()
        .into_iter()
        .filter_map(|r| {
            state
                .role(r)
                .map(|row| (row.name.clone(), row.host.clone()))
        })
        .collect();
    names.sort();
    let q = |s: &str| format!("`{}`", s.replace('`', "``"));
    match persona {
        Persona::MySql84 if names.is_empty() => Some("NONE".to_owned()),
        Persona::MySql84 => Some(
            names
                .iter()
                .map(|(n, h)| format!("{}@{}", q(n), q(h)))
                .collect::<Vec<_>>()
                .join(","),
        ),
        Persona::MariaDb => names.first().map(|(n, _)| n.clone()),
    }
}

/// The session's own grants and roles as `information_schema`'s privilege
/// and role tables list them (SE642): its direct grants and the roles it
/// can use (`sprig_auth::authz::show::privilege_rows`), and its active
/// roles (`ENABLED_ROLES`) by name and host, sorted. `None` for an
/// operator or a catalog without the module.
#[must_use]
pub fn privilege_rows(
    ts: &TenantSession,
) -> Option<(
    sprig_auth::authz::show::PrivilegeRows,
    Vec<(String, String)>,
)> {
    let cat = ts.catalog()?;
    let user = ts.principal.user_id?;
    let _ = privileges(ts, cat); // the login's default roles, once
    let state = AuthzState::of(cat)?;
    let acc = sprig_auth::authz::stmt::AccountRef {
        name: ts.principal.user.clone(),
        host: ts.principal.host.clone(),
    };
    let rows = sprig_auth::authz::show::privilege_rows(state, cat, user, &acc);
    let mut enabled: Vec<(String, String)> = ts
        .authz
        .active()
        .into_iter()
        .filter_map(|r| {
            state
                .role(r)
                .map(|row| (row.name.clone(), row.host.clone()))
        })
        .collect();
    enabled.sort();
    Some((rows, enabled))
}

/// The session's engine (read from `auth.authorizer` once).
fn session_engine(ts: &TenantSession, cat: &TenantCatalog) -> Option<Arc<dyn Authorizer>> {
    ts.authz
        .engine
        .get_or_init(|| engine_for(ts.services(), cat))
        .clone()
}

/// Nothing at all: the rights of a session whose engine is unknown.
fn nothing() -> Arc<dyn SessionGrants> {
    Arc::new(CompiledPrivileges::default())
}

/// The session's privileges at `cat` (compiled once per snapshot and
/// active-role set). Active roles no longer granted drop out.
#[must_use]
pub fn privileges(ts: &TenantSession, cat: &TenantCatalog) -> Arc<dyn SessionGrants> {
    let Some(user) = ts.principal.user_id else {
        return Arc::new(CompiledPrivileges::everything());
    };
    let Some(engine) = session_engine(ts, cat) else {
        return nothing();
    };
    // Token roles are granted for the session's life and active from
    // login with the default roles; SET ROLE may drop them.
    let token = token_roles(ts, cat);
    let active = {
        let mut a = lock(&ts.authz.active);
        let all = || {
            ts.services().settings.get(
                &ACTIVATE_ALL_ROLES_ON_LOGIN,
                &cat.setting_ctx(&ts.services().dc),
                Some(&cat.settings),
            )
        };
        if a.is_none() {
            let mut at_login = engine.active_roles(cat, user, None, all());
            for r in &token {
                if !at_login.contains(r) {
                    at_login.push(*r);
                }
            }
            *a = Some(at_login);
        }
        let chosen = a.as_deref().unwrap_or_default();
        let mut active = engine.active_roles(cat, user, Some(chosen), false);
        for r in chosen {
            if token.contains(r) && !active.contains(r) {
                active.push(*r);
            }
        }
        active
    };
    let mut g = lock(&ts.authz.compiled);
    if let Some((a, c, roles, p)) = &*g
        && *a == cat.auth_version
        && *c == cat.version
        && *roles == active
    {
        return Arc::clone(p);
    }
    metrics::counter!("sprig_auth_compiles_total").increment(1);
    let p = engine.session(
        cat,
        &Subject {
            user,
            roles: &active,
        },
    );
    *g = Some((cat.auth_version, cat.version, active, Arc::clone(&p)));
    p
}

/// The privileges of `user` at `cat` with the roles active at login, for
/// front ends without a SQL session (the Kafka listener): every right for a
/// principal without a user id (operators), none when the engine is
/// unknown. Not cached; callers cache by `(cat.version, cat.auth_version)`.
#[must_use]
pub fn grants_of(
    svc: &TenantServices,
    cat: &TenantCatalog,
    user: Option<sprig_common::ids::UserId>,
) -> Arc<dyn SessionGrants> {
    let Some(user) = user else {
        return Arc::new(CompiledPrivileges::everything());
    };
    let Some(engine) = engine_for(svc, cat) else {
        return nothing();
    };
    let all = svc.settings.get(
        &ACTIVATE_ALL_ROLES_ON_LOGIN,
        &cat.setting_ctx(&svc.dc),
        Some(&cat.settings),
    );
    let roles = engine.active_roles(cat, user, None, all);
    engine.session(
        cat,
        &Subject {
            user,
            roles: &roles,
        },
    )
}

/// What [`account_statement`] answers.
#[derive(Debug)]
pub enum AccountAnswer {
    /// OK with notes.
    Ok(Vec<super::session::LocalWarning>),
    /// `SHOW GRANTS`.
    Rows(LocalAnswer),
}

/// When `stmt` grants or revokes on `[db.]name`, which names no relation
/// in `cat` but a MongoDB collection of the document store: the catalog
/// brought to the store's collections (`mongo::collcat`), so the grant
/// lands on the collection's object. `None`: nothing to do.
///
/// # Errors
/// The catalog's.
async fn collection_named(
    ts: &TenantSession,
    cat: &Arc<TenantCatalog>,
    stmt: &AccountStmt,
    current: Option<&str>,
) -> Result<Option<Arc<TenantCatalog>>> {
    use sprig_auth::authz::privilege::ObjectType;
    use sprig_auth::authz::stmt::GrantOn;
    let (AccountStmt::Grant { on, .. } | AccountStmt::Revoke { on, .. }) = stmt else {
        return Ok(None);
    };
    let GrantOn::Object {
        db,
        name,
        kind: ObjectType::Table,
    } = on
    else {
        return Ok(None);
    };
    let Some(db) = db.as_deref().or(current) else {
        return Ok(None);
    };
    match crate::mongo::collcat::ensure_named(ts, cat, db, name).await? {
        Some(c) => Ok(Some(c)),
        // A key-value namespace's relation (P8 slice 2b).
        None => crate::engine::kvcat::ensure_named(ts, cat, db, name).await,
    }
}

/// Runs an account statement for the session; waits until this gateway's
/// snapshot has the change and its backend grants are applied, so the
/// next statement (and MariaDB) sees it.
///
/// # Errors
/// The statement's MySQL error, or the catalog's.
#[allow(clippy::too_many_lines)] // the context, the statement, the wait
pub async fn account_statement(
    ts: &mut TenantSession,
    cat: &Arc<TenantCatalog>,
    stmt: &AccountStmt,
    persona: Persona,
    current: Option<&str>,
    charset: u16,
) -> Result<AccountAnswer> {
    let Some(user) = ts.principal.user_id else {
        return Err(account_sql::need_privilege("CREATE USER"));
    };
    // A MongoDB collection named before the catalog has its object.
    let collection_cat = collection_named(ts, cat, stmt, current).await?;
    let cat = collection_cat.as_ref().unwrap_or(cat);
    let compiled = privileges(ts, cat);
    let engine =
        session_engine(ts, cat).ok_or_else(|| account_sql::need_privilege("CREATE USER"))?;
    let svc = Arc::clone(ts.services());
    let ctx = cat.setting_ctx(&svc.dc);
    let hashing = sprig_auth::admin::Hashing {
        caching_sha2_rounds: u32::try_from(svc.settings.get(
            &sprig_auth::settings::CACHING_SHA2_ROUNDS,
            &ctx,
            Some(&cat.settings),
        ))
        .unwrap_or(5000),
        native: svc.settings.get(
            &sprig_auth::settings::MYSQL_NATIVE_PASSWORD,
            &ctx,
            Some(&cat.settings),
        ),
        // Every password also gets SCRAM verifiers.
        scram_sha256_iterations: u32::try_from(svc.settings.get(
            &sprig_auth::settings::SCRAM_SHA256_ITERATIONS,
            &ctx,
            Some(&cat.settings),
        ))
        .unwrap_or(sprig_auth::scram::DEFAULT_SCRAM_ITERATIONS),
        scram_sha512_iterations: u32::try_from(svc.settings.get(
            &sprig_auth::settings::SCRAM_SHA512_ITERATIONS,
            &ctx,
            Some(&cat.settings),
        ))
        .unwrap_or(sprig_auth::scram::DEFAULT_SCRAM_ITERATIONS),
    };
    let unsafe_error = svc
        .settings
        .get(&UNSAFE_PRIVILEGE_ACTION, &ctx, Some(&cat.settings))
        == "error";
    let partial_revokes = svc.settings.get(
        &sprig_auth::authz::settings::PARTIAL_REVOKES,
        &ctx,
        Some(&cat.settings),
    );
    let client_host = ts.principal.client_ip.to_string();
    let lctn = ts.lower_case_table_names();
    let active = ts.authz.active();
    let token = token_roles(ts, cat);
    let policy = sprig_auth::SettingsPolicy::new(svc.settings.clone(), svc.dc.clone());
    let audit = sprig_auth::audit::LogAudit::default();
    let tenant_name = ts.principal.tenant_name.clone();
    let outcome = {
        let actx = AccountCtx {
            tenant_name: tenant_name.as_deref(),
            policy: &policy,
            audit: &audit,
            catalog: &svc.auth,
            snapshot: cat,
            tenant: ts.tenant,
            user,
            user_name: &ts.principal.user,
            user_host: &ts.principal.host,
            client_host: &client_host,
            persona,
            current_db: current,
            lower_case_table_names: lctn,
            privileges: &*compiled,
            active_roles: &active,
            token_roles: &token,
            hashing,
            unsafe_error,
            partial_revokes,
            clock: &*svc.clock,
        };
        engine.account_statement(&actx, stmt).await?
    };
    match outcome {
        Outcome::Ok {
            notes,
            auth_version,
        } => {
            if let Some(v) = auth_version {
                let fresh = await_auth(&svc, ts.tenant, v).await;
                if let Some(c) = fresh {
                    // 39229: sinks whose owner lost
                    // (or regained) access to their source.
                    super::sink_owners::after_grants(&svc, &c, lctn).await;
                    svc.authz.ensure(&svc, &c).await;
                }
            }
            Ok(AccountAnswer::Ok(
                notes
                    .into_iter()
                    .map(|n| super::session::LocalWarning {
                        level: n.level,
                        code: n.code,
                        message: n.message,
                    })
                    .collect(),
            ))
        }
        Outcome::SetRole(roles) => {
            ts.authz.set_active(roles);
            Ok(AccountAnswer::Ok(Vec::new()))
        }
        Outcome::Grants { header, lines } => Ok(AccountAnswer::Rows(LocalAnswer {
            columns: vec![crate::pipeline::text_column(&header, charset)],
            rows: lines
                .into_iter()
                .map(|l| vec![Some(bytes::Bytes::from(l))])
                .collect(),
        })),
    }
}

/// Waits (up to 5 s) until this gateway's cache holds `tenant` at auth
/// version `v` or later; the snapshot, or `None` on timeout.
async fn await_auth(svc: &TenantServices, tenant: TenantId, v: u64) -> Option<Arc<TenantCatalog>> {
    // Every later read on this node reads the change, logins and other
    // sessions included (SE645).
    svc.cache.committed(tenant, 0, v);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(c) = svc.cache.get(tenant, Freshness::Latest).await
            && c.auth_version >= v
        {
            return Some(c);
        }
        if std::time::Instant::now() > deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Facts a check needs about the session.
pub struct CheckCtx<'a> {
    /// The snapshot.
    pub cat: &'a TenantCatalog,
    /// The session's privileges.
    pub p: &'a dyn SessionGrants,
    /// The persona.
    pub persona: Persona,
    /// The user name.
    pub user: &'a str,
    /// The account host.
    pub host: &'a str,
    /// The client address.
    pub client_host: &'a str,
    /// The current logical database.
    pub current: Option<&'a str>,
    /// `lower_case_table_names`.
    pub lctn: bool,
    /// The session's temporary tables.
    pub temp: &'a dyn Fn(Option<&str>, &str) -> bool,
    /// Protected tables the statement's row-level security rewrite covered
    /// (their policies are in the text, or MariaDB's triggers check its
    /// writes).
    pub covered: &'a [sprig_common::ids::ObjectId],
    /// The gateway's own statement (`types.internal`): only these may name
    /// a retrieval index's chunk table.
    pub internal: bool,
}

impl CheckCtx<'_> {
    fn db(&self, db: Option<&str>) -> Option<String> {
        db.or(self.current).map(str::to_owned)
    }

    fn table(&self, db: Option<&str>, name: &str, any: ActionSet) -> Result<()> {
        let Some(db) = self.db(db) else {
            return Ok(());
        };
        if SystemSchema::parse(&db).is_some() || (self.temp)(Some(&db), name) {
            return Ok(());
        }
        let key = database_key(&db, self.lctn);
        let Some(row) = self
            .cat
            .database(&key)
            .filter(|d| d.state == DbState::Active)
        else {
            return Ok(());
        };
        // MongoDB retryable-write records: the document engine writes them
        // in the write's own transaction for any user of the database. Only
        // the engine's internal statements can name a `__sprig_` table, and
        // the writes they record are checked on their collections.
        if name.eq_ignore_ascii_case(sprig_auth::authz::backend::DOC_SESSIONS_TABLE)
            && self.p.sees_database(&key, Some(row.db_id))
        {
            return Ok(());
        }
        // Retrieval indexes' chunk tables: only the gateway's own
        // statements can name them, for a user the retrieval code has
        // checked on the source table (a table-level grant is enough); every
        // hit is checked again on the source through the user's session.
        if self.internal && sprig_ai::retrieval::is_chunk_table(name) {
            return Ok(());
        }
        let okey = object_key(ObjectKind::Table, name, self.lctn);
        let target = self.relation(&key, row.db_id, &okey);
        if let Some(a) = any.iter().find(|a| self.p.allows(*a, target)) {
            // The row-level hook: no engine filters rows yet, and a
            // filter this gateway can't inject must not be skipped.
            if self.p.row_filter(target, a).is_some()
                && !matches!(target, Target::Object { object, .. } if self.covered.contains(&object))
            {
                return Err(
                    if matches!(
                        a,
                        Action::Alter | Action::Index | Action::Drop | Action::Create
                    ) {
                        row_policy_ddl_refused(name)
                    } else {
                        row_filter_unsupported(name)
                    },
                );
            }
            return Ok(());
        }
        let cmd = any.iter().next().map_or("SELECT", Action::command);
        Err(table_denied(
            self.persona,
            cmd,
            self.user,
            self.client_host,
            &db,
            name,
        ))
    }

    /// Table or view `name_key` of database `db`: the live object, else
    /// its name (grants held by name count).
    fn relation<'k>(&self, db_key: &'k str, db: DbId, name_key: &'k str) -> Target<'k> {
        match self
            .cat
            .object(db, Namespace::Relation, name_key)
            .filter(|o| o.state == ObjectState::Active)
        {
            Some(o) => Target::Object {
                db_key,
                db,
                object: o.object_id,
            },
            None => Target::Named { db_key, name_key },
        }
    }

    fn database(&self, db: Option<&str>, action: Action) -> Result<()> {
        let Some(db) = self.db(db) else {
            return Ok(());
        };
        if SystemSchema::parse(&db).is_some() {
            return Ok(());
        }
        let key = database_key(&db, self.lctn);
        if self.p.allows(action, Target::Database { db_key: &key }) {
            return Ok(());
        }
        Err(db_denied(self.user, self.host, &db))
    }

    fn routine(
        &self,
        db: Option<&str>,
        name: &str,
        kind: ObjectType,
        action: Action,
    ) -> Result<()> {
        let Some(db) = self.db(db) else {
            return Ok(());
        };
        if SystemSchema::parse(&db).is_some() {
            return Ok(());
        }
        let key = database_key(&db, self.lctn);
        let Some(row) = self
            .cat
            .database(&key)
            .filter(|d| d.state == DbState::Active)
        else {
            return Ok(());
        };
        let (ns, ok) = match kind {
            ObjectType::Function => (Namespace::Function, ObjectKind::Function),
            _ => (Namespace::Procedure, ObjectKind::Procedure),
        };
        let target = match self
            .cat
            .object(row.db_id, ns, &object_key(ok, name, self.lctn))
            .filter(|o| o.state == ObjectState::Active)
        {
            Some(o) => Target::Object {
                db_key: &key,
                db: row.db_id,
                object: o.object_id,
            },
            None => Target::Database { db_key: &key },
        };
        if self.p.allows(action, target) {
            return Ok(());
        }
        Err(routine_denied(
            action.command(),
            self.user,
            self.client_host,
            &db,
            name,
        ))
    }

    fn need(&self, n: &Need) -> Result<()> {
        match n {
            Need::Table { db, name, any } => self.table(db.as_deref(), name, *any),
            Need::Database { db, action, object } => match object {
                // Creating an object is refused as MySQL words it: for
                // the new table's name.
                Some(o) => {
                    let Some(d) = self.db(db.as_deref()) else {
                        return Ok(());
                    };
                    if SystemSchema::parse(&d).is_some() {
                        return Ok(());
                    }
                    let key = database_key(&d, self.lctn);
                    if self.p.allows(*action, Target::Database { db_key: &key }) {
                        return Ok(());
                    }
                    // The records table (see `table`), created on a
                    // database's first retryable write.
                    if o.eq_ignore_ascii_case(sprig_auth::authz::backend::DOC_SESSIONS_TABLE)
                        && self
                            .p
                            .sees_database(&key, self.cat.database(&key).map(|r| r.db_id))
                    {
                        return Ok(());
                    }
                    // MySQL accepts a table-level grant for the table
                    // being created (CREATE on `db.t`), including one
                    // kept from a dropped table of that name.
                    let okey = object_key(ObjectKind::Table, o, self.lctn);
                    if let Some(row) = self
                        .cat
                        .database(&key)
                        .filter(|r| r.state == DbState::Active)
                        && self
                            .p
                            .allows(*action, self.relation(&key, row.db_id, &okey))
                    {
                        return Ok(());
                    }
                    Err(table_denied(
                        self.persona,
                        action.command(),
                        self.user,
                        self.client_host,
                        &d,
                        o,
                    ))
                }
                None => self.database(db.as_deref(), *action),
            },
            Need::Routine {
                db,
                name,
                kind,
                action,
            } => self.routine(db.as_deref(), name, *kind, *action),
        }
    }
}

/// `CALL [db.]proc`: the procedure's name.
fn call_target(text: &[u8], lex: LexOptions) -> Option<(Option<String>, String)> {
    use sprig_sql::lex::{TokenKind, ident_value};
    let tokens = sprig_sql::lex::lex(text, &lex).ok()?;
    let t: Vec<_> = tokens.iter().filter(|t| !t.kind.is_trivia()).collect();
    let name = |i: usize| -> Option<String> {
        let tk = t.get(i)?;
        tk.kind
            .is_ident_like()
            .then(|| String::from_utf8_lossy(&ident_value(tk.bytes(text))).into_owned())
    };
    if !t.first()?.bytes(text).eq_ignore_ascii_case(b"CALL") {
        return None;
    }
    let first = name(1)?;
    if t.get(2)
        .is_some_and(|d| d.kind == TokenKind::Punct && d.bytes(text) == b".")
    {
        return Some((Some(first), name(3)?));
    }
    Some((None, first))
}

/// Checks one planned statement (see the module docs).
///
/// # Errors
/// The MySQL error the statement is refused with.
pub fn check(cx: &CheckCtx<'_>, sp: &StmtPlan, original: &[u8], lex: &LexOptions) -> Result<()> {
    if cx.p.unrestricted() {
        return Ok(());
    }
    check_text(cx, sp.info.kind, original, *lex)?;
    if sp.info.kind == StmtKind::Use
        && let Some(UseTarget::Database { logical, .. }) = &sp.info.use_target
    {
        let key = database_key(logical, cx.lctn);
        let id = cx.cat.database(&key).map(|d| d.db_id);
        if !cx.p.sees_database(&key, id) {
            return Err(db_denied(cx.user, cx.host, logical));
        }
    }
    if let Some(t) = &sp.info.ddl {
        for n in access::ddl_requirements(t) {
            cx.need(&n)?;
        }
    }
    Ok(())
}

/// The checks of [`check`] that need only the statement's text: the
/// relations of a `SELECT`, `INSERT`, `REPLACE`, `UPDATE` or `DELETE`, and
/// the procedure of a `CALL`.
fn check_text(cx: &CheckCtx<'_>, kind: StmtKind, original: &[u8], lex: LexOptions) -> Result<()> {
    if cx.p.unrestricted() {
        return Ok(());
    }
    match kind {
        StmtKind::Select
        | StmtKind::Insert
        | StmtKind::Replace
        | StmtKind::Update
        | StmtKind::Delete => {
            if let Some(needs) = access::requirements(original, &lex) {
                for n in &needs {
                    cx.need(n)?;
                }
            }
        }
        StmtKind::Call => {
            if let Some((db, name)) = call_target(original, lex) {
                cx.routine(db.as_deref(), &name, ObjectType::Procedure, Action::Execute)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// What a prepared statement was checked with at `COM_STMT_PREPARE`, so
/// `COM_STMT_EXECUTE` can check it again when the session's privileges
/// changed since (MySQL checks at every execute: a `REVOKE` between
/// prepare and execute refuses the execute).
#[derive(Debug, Clone)]
pub struct Recheck {
    kind: StmtKind,
    text: bytes::Bytes,
    lex: LexOptions,
    current: Option<String>,
    compiled: Arc<dyn SessionGrants>,
    /// The tables the prepare-time rewrite covered.
    covered: Vec<sprig_common::ids::ObjectId>,
    /// The row-level security context the text's predicates
    /// were bound with, when it covers protected tables.
    rls_context: Option<String>,
}

impl Recheck {
    /// The default database the statement was prepared in.
    #[must_use]
    pub fn current(&self) -> Option<&str> {
        self.current.as_deref()
    }

    /// The facts of a statement just checked at prepare; `None` for a
    /// session without a snapshot.
    #[must_use]
    pub fn new(
        ts: &TenantSession,
        kind: StmtKind,
        text: &[u8],
        lex: LexOptions,
        current: Option<&str>,
    ) -> Option<Self> {
        let cat = ts.catalog().cloned()?;
        Some(Self {
            kind,
            text: bytes::Bytes::copy_from_slice(text),
            lex,
            current: current.map(str::to_owned),
            rls_context: rls_context(ts, &cat),
            compiled: privileges(ts, &cat),
            covered: ts.rls.covered.clone(),
        })
    }
}

/// The session's row-level security context when its last rewrite
/// covered protected tables (what a prepared text's predicates depend on).
fn rls_context(ts: &TenantSession, cat: &TenantCatalog) -> Option<String> {
    if ts.rls.covered.is_empty() {
        return None;
    }
    rls_context_now(ts, cat)
}

/// The session's row-level security context now, whatever its last
/// statement covered (a recheck compares a prepared text's context with
/// it), with the tables that bind the session: a table with security on
/// and no policy (deny all) and one with security off have the same
/// context otherwise, so disabling it wouldn't prepare a text again.
fn rls_context_now(ts: &TenantSession, cat: &TenantCatalog) -> Option<String> {
    let rls = privileges(ts, cat).row_policies()?;
    let mut bound: Vec<u64> = rls.tables.keys().map(|o| o.0).collect();
    bound.sort_unstable();
    Some(format!(
        "{} {bound:?}",
        super::rls::SessionValues::of(ts, cat).context(&rls)
    ))
}

/// MySQL's 1615: the gateway prepares the client's text again.
fn needs_reprepare() -> SprigError {
    SprigError::standard(
        1615,
        *b"HY000",
        "Prepared statement needs to be re-prepared".to_owned(),
    )
}

/// Checks a prepared statement again at execute when the session's
/// compiled privileges are no longer the ones it was prepared under. The
/// names bind as at prepare (its default database then).
///
/// # Errors
/// As [`check`].
pub fn recheck(ts: &TenantSession, persona: Persona, rc: &Recheck) -> Result<()> {
    let Some(cat) = ts.catalog().cloned() else {
        return Ok(());
    };
    let p = privileges(ts, &cat);
    if Arc::ptr_eq(&p, &rc.compiled) {
        return Ok(());
    }
    // The text's policy predicates were bound at prepare; a new role set or
    // policy change (a policy disabled or dropped too) needs a new text
    // (MySQL's 1615: the executor prepares the client's text again). The
    // context is compared with the session's now, not with its last
    // statement's, which may have covered nothing.
    if rc.rls_context.is_some() && rls_context_now(ts, &cat) != rc.rls_context {
        return Err(needs_reprepare());
    }
    let client_host = ts.principal.client_ip.to_string();
    let lctn = ts.lower_case_table_names();
    let temp = |db: Option<&str>, name: &str| ts.is_temp(db, name);
    let cx = CheckCtx {
        cat: &cat,
        p: &*p,
        persona,
        user: &ts.principal.user,
        host: &ts.principal.host,
        client_host: &client_host,
        current: rc.current.as_deref(),
        lctn,
        temp: &temp,
        covered: &rc.covered,
        internal: ts.types.internal,
    };
    let r = check_text(&cx, rc.kind, &rc.text, rc.lex);
    // A table whose policies bind the session since the prepare (a policy
    // created or row security enabled): the text has no predicates for it.
    // Prepared again, it takes the rewrite as a fresh prepare does.
    // An engine without the gateway's rewrite keeps 39366.
    if r.as_ref()
        .is_err_and(|e| e.code() == Some(sprig_common::SprigCode::RlsUnsupported))
        && p.row_policies().is_some()
    {
        return Err(needs_reprepare());
    }
    if r.is_err() {
        metrics::counter!("sprig_auth_checks_total", "protocol" => "mysql", "result" => "deny")
            .increment(1);
    }
    r
}

/// `SHOW DATABASES` without the tenant-scoped `SHOW DATABASES` privilege:
/// only databases the user holds any privilege in (system schemas stay).
pub fn filter_databases(
    ans: &mut LocalAnswer,
    cat: &TenantCatalog,
    p: &dyn SessionGrants,
    lctn: bool,
) {
    if p.sees_all_databases() {
        return;
    }
    ans.rows.retain(|r| {
        let Some(Some(name)) = r.first() else {
            return true;
        };
        let name = String::from_utf8_lossy(name);
        if SystemSchema::parse(&name).is_some() {
            return true;
        }
        let key = database_key(&name, lctn);
        let id = cat.database(&key).map(|d| d.db_id);
        p.sees_database(&key, id)
    });
}

/// [`check`] for a session at its installed snapshot.
///
/// # Errors
/// As [`check`].
pub fn check_session(
    ts: &TenantSession,
    persona: Persona,
    sp: &StmtPlan,
    original: &[u8],
    lex: &LexOptions,
    current: Option<&str>,
) -> Result<()> {
    let Some(cat) = ts.catalog().cloned() else {
        return Ok(());
    };
    let p = privileges(ts, &cat);
    let client_host = ts.principal.client_ip.to_string();
    let lctn = ts.lower_case_table_names();
    let temp = |db: Option<&str>, name: &str| ts.is_temp(db, name);
    let cx = CheckCtx {
        cat: &cat,
        p: &*p,
        persona,
        user: &ts.principal.user,
        host: &ts.principal.host,
        client_host: &client_host,
        current,
        lctn,
        temp: &temp,
        covered: &ts.rls.covered,
        internal: ts.types.internal,
    };
    let r = check(&cx, sp, original, lex);
    if r.is_err() {
        metrics::counter!("sprig_auth_checks_total", "protocol" => "mysql", "result" => "deny")
            .increment(1);
    }
    r
}

/// Whether the session's privileges allow `needs` (what a statement
/// touches, already known), at its installed snapshot: the statement
/// pipeline's shortcut for plain statements on one table, which checks
/// what [`check_session`] would without parsing the text. Counts no
/// refusal: the caller sends a refused statement the long way, whose check
/// answers it.
#[must_use]
pub fn allows_needs(
    ts: &TenantSession,
    persona: Persona,
    needs: &[Need],
    current: Option<&str>,
) -> bool {
    let Some(cat) = ts.catalog().cloned() else {
        return true;
    };
    let p = privileges(ts, &cat);
    if p.unrestricted() {
        return true;
    }
    let client_host = ts.principal.client_ip.to_string();
    let lctn = ts.lower_case_table_names();
    let temp = |db: Option<&str>, name: &str| ts.is_temp(db, name);
    let cx = CheckCtx {
        cat: &cat,
        p: &*p,
        persona,
        user: &ts.principal.user,
        host: &ts.principal.host,
        client_host: &client_host,
        current,
        lctn,
        temp: &temp,
        covered: &ts.rls.covered,
        internal: ts.types.internal,
    };
    needs.iter().all(|n| cx.need(n).is_ok())
}

/// What a `DROP` statement removes, with `auth.grants_on_drop` resolved at
/// each object's database, read from the session's snapshot before the
/// statement runs. Objects that don't exist (`IF EXISTS`) and temporary
/// tables aren't listed.
#[must_use]
pub fn dropped_objects(
    ts: &TenantSession,
    stmt: &sprig_catalog::ddl::DdlStatement,
    current: Option<&str>,
) -> Vec<Dropped> {
    use sprig_catalog::ddl::DdlStatement;
    let Some(cat) = ts.catalog().cloned() else {
        return Vec::new();
    };
    let svc = ts.services();
    let lctn = ts.lower_case_table_names();
    let keep = |db: sprig_common::ids::DbId| {
        svc.settings.get(
            &GRANTS_ON_DROP,
            &cat.setting_ctx(&svc.dc).with_db(db),
            Some(&cat.settings),
        ) != "drop"
    };
    let live_db = |name: &str| {
        cat.database(&database_key(name, lctn))
            .filter(|d| d.state == DbState::Active)
            .cloned()
    };
    match stmt {
        DdlStatement::DropDatabase { name, .. } => live_db(name)
            .map(|d| Dropped::Database {
                db: d.db_id,
                db_key: d.name_key.clone(),
                keep: keep(d.db_id),
            })
            .into_iter()
            .collect(),
        DdlStatement::DropObjects { kind, names, .. } => names
            .iter()
            .filter(|n| !ts.is_temp(n.db.as_deref().or(current), &n.name))
            .filter_map(|n| {
                let d = live_db(n.db.as_deref().or(current)?)?;
                let o = cat
                    .object(d.db_id, kind.namespace(), &object_key(*kind, &n.name, lctn))
                    .filter(|o| o.state == ObjectState::Active)?;
                Some(Dropped::Object {
                    db: d.db_id,
                    db_key: d.name_key.clone(),
                    object: o.object_id,
                    name_key: o.name_key.clone(),
                    namespace: o.namespace,
                    keep: keep(d.db_id),
                })
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// MongoDB collections whose catalog objects a catalog sync
/// (`mongo::collcat`) renames or drops, handed to the tenant's
/// authorization engine as `RENAME TABLE` and `DROP TABLE` hand theirs:
/// `renamed` before the change (their grants stay with their names),
/// `dropped` after it (grants per `auth.grants_on_drop` at each database,
/// policies deleted). `cat` is the snapshot before the change. Returns the
/// auth version written, if any.
///
/// # Errors
/// The catalog's.
pub(crate) async fn collections_moved(
    svc: &Arc<TenantServices>,
    cat: &TenantCatalog,
    renamed: &[Renamed],
    dropped: &[(DbId, String, sprig_common::ids::ObjectId, String)],
) -> Result<Option<u64>> {
    let Some(engine) = engine_for(svc, cat) else {
        return Ok(None);
    };
    let mut v = None;
    if !renamed.is_empty() {
        v = engine.objects_renamed(&svc.auth, cat, renamed).await?;
    }
    if !dropped.is_empty() {
        let keep = |db: DbId| {
            svc.settings.get(
                &GRANTS_ON_DROP,
                &cat.setting_ctx(&svc.dc).with_db(db),
                Some(&cat.settings),
            ) != "drop"
        };
        let list: Vec<Dropped> = dropped
            .iter()
            .map(|(db, db_key, object, name_key)| Dropped::Object {
                db: *db,
                db_key: db_key.clone(),
                object: *object,
                name_key: name_key.clone(),
                namespace: Namespace::Relation,
                keep: keep(*db),
            })
            .collect();
        v = v.max(engine.objects_dropped(&svc.auth, cat, &list).await?);
    }
    Ok(v)
}

/// Hands what a successful `DROP` removed to the tenant's engine (see
/// [`dropped_objects`]); if it changed grants, waits until this gateway's
/// snapshot has the change and MariaDB's grants follow, so the session's
/// next statement sees it. Failures are logged: the objects are gone.
/// `before`: the snapshot the statement started from, which still has the
/// dropped database's objects (their names keep their grants under
/// `auth.grants_on_drop = keep`, SE1776); the session's own when `None`.
pub async fn objects_dropped(
    ts: &TenantSession,
    dropped: &[Dropped],
    before: Option<Arc<TenantCatalog>>,
) {
    if dropped.is_empty() {
        return;
    }
    let Some(cat) = before.or_else(|| ts.catalog().cloned()) else {
        return;
    };
    let Some(engine) = session_engine(ts, &cat) else {
        return;
    };
    let svc = Arc::clone(ts.services());
    match engine.objects_dropped(&svc.auth, &cat, dropped).await {
        Ok(Some(v)) => {
            if let Some(c) = await_auth(&svc, ts.tenant, v).await {
                svc.authz.ensure(&svc, &c).await;
            }
        }
        Ok(None) => {}
        Err(e) => {
            tracing::warn!(tenant = %ts.tenant, error = %e, "grants of dropped objects not updated");
        }
    }
}

/// The live tables and views a `RENAME TABLE` or `ALTER TABLE ... RENAME`
/// moves away from their names, read from the session's snapshot before the
/// statement runs: each once, under the name it has now. The moves are
/// followed in order, as MariaDB applies them, so
/// `RENAME TABLE a TO tmp, b TO a, tmp TO b` lists `a` and `b`. Sources
/// that don't exist and temporary tables aren't listed.
#[must_use]
pub fn renamed_objects(
    ts: &TenantSession,
    stmt: &sprig_catalog::ddl::DdlStatement,
    current: Option<&str>,
) -> Vec<Renamed> {
    use sprig_catalog::ddl::{DdlStatement, ObjectName};
    let Some(cat) = ts.catalog().cloned() else {
        return Vec::new();
    };
    let lctn = ts.lower_case_table_names();
    // RENAME TABLE resolves an unqualified new name in the current
    // database; ALTER TABLE ... RENAME in the table's own.
    let (pairs, alter): (Vec<(&ObjectName, &ObjectName)>, bool) = match stmt {
        DdlStatement::RenameTables { pairs, .. } => {
            (pairs.iter().map(|(a, b)| (a, b)).collect(), false)
        }
        DdlStatement::AlterObject {
            kind,
            name,
            rename_to: Some(to),
            ..
        } if kind.namespace() == Namespace::Relation => (vec![(name, to)], true),
        _ => return Vec::new(),
    };
    let live_db = |name: &str| {
        cat.database(&database_key(name, lctn))
            .filter(|d| d.state == DbState::Active)
            .cloned()
    };
    // Names the earlier moves took (Some(object)) or freed (None).
    let mut overlay: HashMap<(String, String), Option<sprig_common::ids::ObjectId>> =
        HashMap::new();
    let mut out: Vec<Renamed> = Vec::new();
    for (from, to) in pairs {
        let Some(fdb) = from.db.as_deref().or(current) else {
            continue;
        };
        let tdb_name = to.db.as_deref().or(if alter { Some(fdb) } else { current });
        let fkey = (
            database_key(fdb, lctn),
            object_key(ObjectKind::Table, &from.name, lctn),
        );
        let source = match overlay.get(&fkey) {
            Some(id) => *id,
            None if ts.is_temp(Some(fdb), &from.name) => None,
            None => {
                let found = live_db(fdb).and_then(|d| {
                    cat.object(d.db_id, Namespace::Relation, &fkey.1)
                        .filter(|o| o.state == ObjectState::Active)
                        .map(|o| (d, o.clone()))
                });
                found.map(|(d, o)| {
                    if !out.iter().any(|r| r.object == o.object_id) {
                        out.push(Renamed {
                            db: d.db_id,
                            db_key: d.name_key.clone(),
                            object: o.object_id,
                            name_key: o.name_key.clone(),
                        });
                    }
                    o.object_id
                })
            }
        };
        let Some(id) = source else {
            continue;
        };
        overlay.insert(fkey, None);
        if let Some(t) = tdb_name {
            overlay.insert(
                (
                    database_key(t, lctn),
                    object_key(ObjectKind::Table, &to.name, lctn),
                ),
                Some(id),
            );
        }
    }
    out
}

/// Hands the tables and views a rename is about to move (see
/// [`renamed_objects`]) to the tenant's engine before the statement runs:
/// with `mysql_grants` their grants become grants held by their current
/// names, which give the same rights until the rename and stay with the
/// names after it, as MySQL's do. Failures are logged and the rename goes
/// ahead (its grants then follow the table, the behaviour before).
pub async fn objects_renamed(ts: &TenantSession, renamed: &[Renamed]) {
    if renamed.is_empty() {
        return;
    }
    let Some(cat) = ts.catalog().cloned() else {
        return;
    };
    let Some(engine) = session_engine(ts, &cat) else {
        return;
    };
    let svc = Arc::clone(ts.services());
    match engine.objects_renamed(&svc.auth, &cat, renamed).await {
        Ok(Some(v)) => {
            // This gateway's snapshot has it before the rename commits.
            let _ = await_auth(&svc, ts.tenant, v).await;
        }
        Ok(None) => {}
        Err(e) => {
            tracing::warn!(tenant = %ts.tenant, error = %e, "grants of renamed tables not moved to their names");
        }
    }
}

/// Which databases a session may see in `SHOW DATABASES` (all its forms)
/// and `information_schema`: those it holds any privilege in, or all with
/// the tenant-scoped `SHOW DATABASES` privilege.
#[derive(Debug, Clone)]
pub struct DbVisibility(Option<(Arc<dyn SessionGrants>, bool)>);

impl DbVisibility {
    /// The session's, at its installed snapshot.
    #[must_use]
    pub fn of(ts: &TenantSession) -> Self {
        let Some(cat) = ts.catalog().cloned() else {
            return Self(None);
        };
        let p = privileges(ts, &cat);
        if p.sees_all_databases() {
            return Self(None);
        }
        Self(Some((p, ts.lower_case_table_names())))
    }

    /// Whether `db` is listed.
    #[must_use]
    pub fn allows(&self, db: &sprig_sql::names::LogicalDb) -> bool {
        match &self.0 {
            None => true,
            Some((p, lctn)) => p.sees_database(&database_key(&db.name, *lctn), Some(db.id)),
        }
    }
}

/// [`filter_databases`] for a session.
pub fn filter_session_databases(ts: &TenantSession, ans: &mut LocalAnswer) {
    let Some(cat) = ts.catalog().cloned() else {
        return;
    };
    let p = privileges(ts, &cat);
    let lctn = ts.lower_case_table_names();
    filter_databases(ans, &cat, &*p, lctn);
}

/// The settings privileges:
///
/// | Operation | Needs | Refused with |
/// |---|---|---|
/// | values on a table | `ALTER` on it | 1142 |
/// | values on a database | `ALTER` on it | 1044 |
/// | tenant values, any bounds | `SPRIG_SETTINGS_ADMIN` on `*.*` | 1227 |
/// | a descendant tenant | `SPRIG_TENANT_ADMIN` | 1227 |
/// | `SHOW SPRIG SETTINGS FOR` a table or database | any privilege on it | 1142, 1044 |
///
/// `db` and `table` are the logical names of a database or table target.
///
/// # Errors
/// As the table says.
#[allow(clippy::too_many_arguments)] // one flag per kind of statement
pub fn settings_check(
    ts: &TenantSession,
    target: sprig_catalog::Target,
    descendant: bool,
    bounds: bool,
    show: bool,
    db: Option<&str>,
    table: Option<&str>,
    persona: Persona,
) -> Result<()> {
    let Some(cat) = ts.catalog().cloned() else {
        return Ok(());
    };
    let p = privileges(ts, &cat);
    let lctn = ts.lower_case_table_names();
    let name = db.unwrap_or_default();
    let key = database_key(name, lctn);
    let op = match target {
        _ if descendant => SettingsOp::Descendant,
        sprig_catalog::Target::Tenant => SettingsOp::Tenant { show },
        _ if bounds && !show => SettingsOp::Bounds,
        sprig_catalog::Target::Database(id) => SettingsOp::Database {
            db_key: &key,
            db: id,
            show,
        },
        sprig_catalog::Target::Object(o) => SettingsOp::Object {
            db_key: &key,
            db: cat
                .objects
                .get(o)
                .map_or(sprig_common::ids::DbId(0), |r| r.db_id),
            object: o,
            show,
        },
    };
    match p.settings(op) {
        Ok(()) => Ok(()),
        Err(SettingsDenied::TenantAdmin) => Err(account_sql::need_privilege("SPRIG_TENANT_ADMIN")),
        Err(SettingsDenied::SettingsAdmin) => {
            Err(account_sql::need_privilege("SPRIG_SETTINGS_ADMIN"))
        }
        Err(SettingsDenied::Target) => match op {
            SettingsOp::Object { .. } => Err(table_denied(
                persona,
                if show { "SELECT" } else { "ALTER" },
                &ts.principal.user,
                &ts.principal.client_ip.to_string(),
                name,
                table.unwrap_or_default(),
            )),
            _ => Err(db_denied(&ts.principal.user, &ts.principal.host, name)),
        },
    }
}

/// Whether `information_schema.SPRIG_SETTINGS` shows database `db` and
/// object `object` rows to the session (any privilege on them).
#[must_use]
pub fn settings_visible(
    ts: &TenantSession,
    cat: &TenantCatalog,
    db: &str,
    db_id: sprig_common::ids::DbId,
    object: Option<sprig_common::ids::ObjectId>,
) -> bool {
    let p = privileges(ts, cat);
    let key = database_key(db, ts.lower_case_table_names());
    let op = match object {
        None => SettingsOp::Database {
            db_key: &key,
            db: db_id,
            show: true,
        },
        Some(o) => SettingsOp::Object {
            db_key: &key,
            db: db_id,
            object: o,
            show: true,
        },
    };
    p.settings(op).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_targets() {
        let lex = LexOptions::for_persona(Persona::MariaDb);
        assert_eq!(
            call_target(b"CALL shop.p_count(@n)", lex),
            Some((Some("shop".into()), "p_count".into()))
        );
        assert_eq!(call_target(b"call `p` ()", lex), Some((None, "p".into())));
        assert_eq!(call_target(b"SELECT 1", lex), None);
    }
}
