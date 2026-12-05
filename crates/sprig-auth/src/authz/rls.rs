//! Row-level security's catalog and per-session view.
//!
//! - **Tables** (module `rls`, as the tenant's catalog records:
//!   `row_policies/<policy_id>` and `row_security/<object_id>`; a policy's
//!   name is unique per object, checked inside the auth change):
//!   `row_policies` and `row_security`, one row per object whose
//!   security was ever switched: `enabled`, `forced`, and the auth version
//!   whose MariaDB write checks (triggers) are deployed (`checks_version`,
//!   against `changed_version`, which every policy change of the object
//!   moves). Both change with the auth version, so a policy reaches every
//!   gateway like a `REVOKE`.
//! - **[`RlsExtension`]** loads [`RlsState`] into every snapshot.
//! - **[`compile`]**: per session (user, active roles), the protected
//!   tables that bind it and the policies that apply to it:
//!
//! ```text
//! table T binds the session when
//!   T has security enabled
//!   and the session lacks BYPASS RLS on T (tenant, database or object)
//!   and (T is FORCEd or the session lacks ALTER on T)   -- managers, as
//!                                                          PostgreSQL's owner
//! policy p applies when it is PUBLIC or names the user or an active role
//! USING(cmd)  = (OR of permissive p.using) AND (AND of restrictive p.using)
//!               over applicable p with cmd, USING given; no permissive: FALSE
//! CHECK(cmd)  = the same over p.check, else p.using     (INSERT, UPDATE)
//! ```

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sprig_catalog::records::{self, Pk, RecordTx};
use sprig_catalog::{
    CatalogExtension, ExtState, Migration, Module, SnapshotTx, TenantCatalog, VersionKind,
};
use sprig_common::ids::{DbId, ObjectId, RoleId, UserId};
use sprig_common::{Result, SprigError};

use super::compile::{CompiledPrivileges, Target};
use super::privilege::Action;
use super::store::Grantee;
use crate::rec::{ROW_POLICIES, ROW_SECURITY};

/// The module name in the catalog's format records.
pub const MODULE: &str = "rls";

/// The module's migrations: none (its rows are engine records).
pub static RLS_MIGRATIONS: &[Migration] = &[];

/// The `rls` module.
pub const RLS_MODULE: Module = Module {
    name: MODULE,
    migrations: RLS_MIGRATIONS,
};

/// Command bits (as `sprig_sql::rls::stmt::Commands`).
pub mod cmd {
    /// `SELECT`.
    pub const SELECT: u8 = 1;
    /// `INSERT`.
    pub const INSERT: u8 = 2;
    /// `UPDATE`.
    pub const UPDATE: u8 = 4;
    /// `DELETE`.
    pub const DELETE: u8 = 8;
}

/// One `row_policies` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyRow {
    /// The id.
    pub policy_id: u32,
    /// The table.
    pub object_id: ObjectId,
    /// The name.
    pub name: String,
    /// `AS RESTRICTIVE`.
    pub restrictive: bool,
    /// Command bits ([`cmd`]).
    pub commands: u8,
    /// The grantees; empty is `PUBLIC`.
    pub grantees: Vec<Grantee>,
    /// `USING`, logical names.
    pub using_expr: Option<String>,
    /// `WITH CHECK`.
    pub check_expr: Option<String>,
    /// `USING` as a MongoDB filter (extended JSON), for collections'
    /// policies made by `sprigCreatePolicy`.
    pub using_mongo: Option<String>,
    /// `WITH CHECK` as a MongoDB filter.
    pub check_mongo: Option<String>,
    /// Who created it.
    pub created_by: UserId,
    /// The auth version of its last change.
    pub changed_version: u64,
    /// The `USING` and `WITH CHECK` texts the row holds, when its MongoDB
    /// forms compile to other SQL now (a translator fix since it was
    /// created): [`Self::using_expr`] and [`Self::check_expr`] are then the
    /// new SQL, and the row is rewritten (see [`set_mongo_compiler`]).
    pub stored_exprs: Option<(Option<String>, Option<String>)>,
}

impl PolicyRow {
    fn applies_to(&self, user: UserId, roles: &[RoleId]) -> bool {
        self.grantees.is_empty()
            || self.grantees.iter().any(|g| match g {
                Grantee::User(u) => *u == user,
                Grantee::Role(r) => roles.contains(r),
            })
    }
}

/// One `row_security` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecurityRow {
    /// The table.
    pub object_id: ObjectId,
    /// Its database.
    pub db_id: DbId,
    /// `ENABLE ROW LEVEL SECURITY`.
    pub enabled: bool,
    /// `FORCE ROW LEVEL SECURITY`.
    pub forced: bool,
    /// The `changed_version` whose write checks are deployed.
    pub checks_version: u64,
    /// The auth version of the object's last policy or switch change.
    pub changed_version: u64,
}

impl SecurityRow {
    /// Whether MariaDB's write checks match the current policies.
    #[must_use]
    pub fn checks_current(&self) -> bool {
        self.checks_version >= self.changed_version
    }
}

/// The module's rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RlsRows {
    /// Every policy.
    pub policies: Vec<PolicyRow>,
    /// Every switch row.
    pub security: Vec<SecurityRow>,
}

/// One tenant's policies at one auth version, indexed.
#[derive(Debug, Clone, Default)]
pub struct RlsState {
    migrated: bool,
    rows: Arc<RlsRows>,
    by_object: HashMap<ObjectId, Vec<usize>>,
    security: HashMap<ObjectId, SecurityRow>,
}

impl ExtState for RlsState {
    fn bytes(&self) -> usize {
        128 + self.rows.policies.len() * 512 + self.rows.security.len() * 48
    }
}

impl RlsState {
    /// The state of `rows`.
    #[must_use]
    pub fn new(rows: RlsRows) -> Self {
        let mut by_object: HashMap<ObjectId, Vec<usize>> = HashMap::new();
        for (i, p) in rows.policies.iter().enumerate() {
            by_object.entry(p.object_id).or_default().push(i);
        }
        let security = rows.security.iter().map(|s| (s.object_id, *s)).collect();
        Self {
            migrated: true,
            rows: Arc::new(rows),
            by_object,
            security,
        }
    }

    /// The tenant's state in `catalog`, if the extension is registered.
    #[must_use]
    pub fn of(catalog: &TenantCatalog) -> Option<&RlsState> {
        catalog.ext.get::<RlsState>(MODULE)
    }

    /// Whether the module's tables exist.
    #[must_use]
    pub fn is_migrated(&self) -> bool {
        self.migrated
    }

    /// All rows.
    #[must_use]
    pub fn rows(&self) -> &RlsRows {
        &self.rows
    }

    /// The policies of `object`.
    pub fn policies_of(&self, object: ObjectId) -> impl Iterator<Item = &PolicyRow> {
        self.by_object
            .get(&object)
            .into_iter()
            .flatten()
            .map(|i| &self.rows.policies[*i])
    }

    /// The switches of `object`.
    #[must_use]
    pub fn security(&self, object: ObjectId) -> Option<&SecurityRow> {
        self.security.get(&object)
    }

    /// Whether any table has security enabled.
    #[must_use]
    pub fn any_enabled(&self) -> bool {
        self.security.values().any(|s| s.enabled)
    }

    /// Policies whose row still holds SQL their MongoDB forms no longer
    /// compile to ([`PolicyRow::stored_exprs`]).
    pub fn recompiled(&self) -> impl Iterator<Item = &PolicyRow> {
        self.rows
            .policies
            .iter()
            .filter(|p| p.stored_exprs.is_some())
    }
}

/// A protected table as one session sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRls {
    /// The table.
    pub object: ObjectId,
    /// Its database.
    pub db: DbId,
    /// The policies that apply to the session.
    pub policies: Vec<PolicyRow>,
    /// Whether MariaDB's write checks are deployed for the current
    /// policies.
    pub checks_current: bool,
    /// Whether they (and the policy view) were ever deployed: the view
    /// exists, perhaps a policy change behind (the rewrite still applies
    /// the current policies).
    pub checks_deployed: bool,
}

/// Which expression of a policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clause {
    /// `USING`: rows a command sees.
    Using,
    /// `WITH CHECK` (else `USING`): new row versions.
    Check,
}

/// One policy's expression in a combination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Term<'a> {
    /// The policy.
    pub policy: &'a PolicyRow,
    /// Its expression text.
    pub expr: &'a str,
}

/// A combination: OR of `permissive`, AND of `restrictive`; no permissive
/// term denies everything.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Combination<'a> {
    /// OR-ed.
    pub permissive: Vec<Term<'a>>,
    /// AND-ed.
    pub restrictive: Vec<Term<'a>>,
}

impl TableRls {
    /// The terms for command bit `c` ([`cmd`]) and clause `k`.
    #[must_use]
    pub fn combination(&self, c: u8, k: Clause) -> Combination<'_> {
        let mut out = Combination::default();
        for p in &self.policies {
            if p.commands & c == 0 {
                continue;
            }
            let e = match k {
                Clause::Using => p.using_expr.as_deref(),
                Clause::Check => p.check_expr.as_deref().or(p.using_expr.as_deref()),
            };
            let Some(expr) = e else { continue };
            let t = Term { policy: p, expr };
            if p.restrictive {
                out.restrictive.push(t);
            } else {
                out.permissive.push(t);
            }
        }
        out
    }
}

/// A session's row-level security at one snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionRls {
    /// The tables that bind the session.
    pub tables: HashMap<ObjectId, Arc<TableRls>>,
    /// Tables with security on that don't bind the session (bypass,
    /// managers of unforced tables).
    pub exempt: Vec<ObjectId>,
    /// `BYPASS RLS` at tenant level.
    pub bypass: bool,
    /// Ids of every policy that applies to the session, sorted.
    pub policy_ids: Vec<u32>,
    /// The auth version compiled at.
    pub auth_version: u64,
}

impl SessionRls {
    /// Whether no table binds the session.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }
}

/// Compiles `user`'s row-level security from `c` (its privileges at the
/// same snapshot) and the tenant's [`RlsState`].
#[must_use]
pub fn compile(cat: &TenantCatalog, c: &CompiledPrivileges, user: UserId) -> SessionRls {
    let Some(state) = RlsState::of(cat) else {
        return SessionRls::default();
    };
    let mut out = SessionRls {
        auth_version: cat.auth_version,
        bypass: !c.everything && c.tenant.has(Action::BypassRls),
        ..SessionRls::default()
    };
    if c.everything || !state.any_enabled() {
        return out;
    }
    let mut ids = Vec::new();
    for s in state.security.values().filter(|s| s.enabled) {
        let Some(obj) = cat.objects.get(s.object_id) else {
            continue;
        };
        let Some(db) = cat.databases.get(obj.db_id) else {
            continue;
        };
        let target = Target::Object {
            db_key: &db.name_key,
            db: obj.db_id,
            object: s.object_id,
        };
        let manager = c.allows(Action::Alter, target);
        if c.allows(Action::BypassRls, target) || (manager && !s.forced) {
            out.exempt.push(s.object_id);
            continue;
        }
        let policies: Vec<PolicyRow> = state
            .policies_of(s.object_id)
            .filter(|p| p.applies_to(user, &c.roles))
            .cloned()
            .collect();
        ids.extend(policies.iter().map(|p| p.policy_id));
        out.tables.insert(
            s.object_id,
            Arc::new(TableRls {
                object: s.object_id,
                db: obj.db_id,
                policies,
                checks_current: s.checks_current(),
                checks_deployed: s.checks_version > 0,
            }),
        );
    }
    ids.sort_unstable();
    ids.dedup();
    out.policy_ids = ids;
    out.exempt.sort_unstable();
    out
}

/// The `rls` module's tables in the tenant's catalog records. Every method
/// takes the record transaction to run in: an auth change's for writes, a
/// snapshot's for loads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RlsStore;

/// The id counter of policies.
pub const POLICY_COUNTER: &str = "row_policies";

/// A `row_policies` row as stored. The texts are kept as the old columns
/// held them: `commands` as the `SET` text, `grantees` and the MongoDB
/// forms as JSON text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PolicyRec {
    policy_id: u32,
    object_id: u64,
    /// Compared exactly (unique per object).
    name: String,
    /// `permissive` or `restrictive`.
    mode: String,
    /// [`commands_text`].
    commands: String,
    /// [`grantees_json`].
    grantees: String,
    element: u32,
    using_expr: Option<String>,
    check_expr: Option<String>,
    using_mongo: Option<String>,
    check_mongo: Option<String>,
    created_by: u32,
    changed_version: u64,
}

/// A `row_security` row as stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct SecurityRec {
    object_id: u64,
    db_id: u32,
    enabled: bool,
    forced: bool,
    checks_version: u64,
    changed_version: u64,
}

impl From<SecurityRec> for SecurityRow {
    fn from(r: SecurityRec) -> Self {
        SecurityRow {
            object_id: ObjectId(r.object_id),
            db_id: DbId(r.db_id),
            enabled: r.enabled,
            forced: r.forced,
            checks_version: r.checks_version,
            changed_version: r.changed_version,
        }
    }
}

fn policy_pk(id: u32) -> Pk {
    Pk::new().u32(id)
}

fn security_pk(object: ObjectId) -> Pk {
    Pk::new().u64(object.0)
}

/// The `TEXT` columns' limit (bytes).
const TEXT_MAX: usize = 65_535;

/// 1406 for a policy name or expression longer than the old columns kept.
fn check_policy_texts(
    name: Option<&str>,
    using_expr: Option<&str>,
    check_expr: Option<&str>,
) -> Result<()> {
    if let Some(n) = name {
        super::store::check_chars("name", n, 64)?;
    }
    if using_expr.is_some_and(|e| e.len() > TEXT_MAX) {
        return Err(super::store::too_long("using_expr"));
    }
    if check_expr.is_some_and(|e| e.len() > TEXT_MAX) {
        return Err(super::store::too_long("check_expr"));
    }
    Ok(())
}

/// The check MariaDB put on a `JSON` column (`JSON_VALID`): 4025 for text
/// that isn't JSON.
fn check_json(column: &str, v: Option<&str>) -> Result<()> {
    match v {
        Some(t) if serde_json::from_str::<serde::de::IgnoredAny>(t).is_err() => {
            Err(SprigError::backend(
                4025,
                *b"23000",
                format!("catalog statement failed (4025): CONSTRAINT `{column}` failed"),
            ))
        }
        _ => Ok(()),
    }
}

fn commands_of(set: &str) -> u8 {
    set.split(',').fold(0, |a, p| {
        a | match p.trim() {
            "select" => cmd::SELECT,
            "insert" => cmd::INSERT,
            "update" => cmd::UPDATE,
            "delete" => cmd::DELETE,
            _ => 0,
        }
    })
}

/// The catalog's `SET` text for command bits.
#[must_use]
pub fn commands_text(bits: u8) -> String {
    let mut v = Vec::new();
    for (b, n) in [
        (cmd::SELECT, "select"),
        (cmd::INSERT, "insert"),
        (cmd::UPDATE, "update"),
        (cmd::DELETE, "delete"),
    ] {
        if bits & b != 0 {
            v.push(n);
        }
    }
    v.join(",")
}

/// `grantees` as stored: `[{"user": 7}, {"role": 3}]`.
#[must_use]
pub fn grantees_json(g: &[Grantee]) -> String {
    let items: Vec<String> = g
        .iter()
        .map(|x| match x {
            Grantee::User(u) => format!("{{\"user\":{}}}", u.0),
            Grantee::Role(r) => format!("{{\"role\":{}}}", r.0),
        })
        .collect();
    format!("[{}]", items.join(","))
}

fn grantees_of(json: &str) -> Result<Vec<Grantee>> {
    let v: serde_json::Value = serde_json::from_str(json)
        .map_err(|e| SprigError::internal(format!("rls catalog: grantees: {e}")))?;
    let mut out = Vec::new();
    for item in v.as_array().into_iter().flatten() {
        let id = |k: &str| {
            item.get(k)
                .and_then(serde_json::Value::as_u64)
                .and_then(|n| u32::try_from(n).ok())
        };
        if let Some(u) = id("user") {
            out.push(Grantee::User(UserId(u)));
        } else if let Some(r) = id("role") {
            out.push(Grantee::Role(RoleId(r)));
        }
    }
    Ok(out)
}

/// A policy to write.
#[derive(Debug, Clone)]
pub struct NewPolicy<'a> {
    /// The table.
    pub object: ObjectId,
    /// Its database.
    pub db: DbId,
    /// The name.
    pub name: &'a str,
    /// `AS RESTRICTIVE`.
    pub restrictive: bool,
    /// Command bits.
    pub commands: u8,
    /// Grantees; empty is `PUBLIC`.
    pub grantees: &'a [Grantee],
    /// `USING`.
    pub using_expr: Option<&'a str>,
    /// `WITH CHECK`.
    pub check_expr: Option<&'a str>,
    /// `USING` as a MongoDB filter.
    pub using_mongo: Option<&'a str>,
    /// `WITH CHECK` as a MongoDB filter.
    pub check_mongo: Option<&'a str>,
    /// Who creates it.
    pub by: UserId,
}

impl RlsStore {
    /// The tables.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Whether the module's tables exist: always (engine records need no
    /// migration).
    #[must_use]
    pub const fn migrated(&self) -> bool {
        true
    }

    /// Creates the module's tables: nothing to do (engine records need no
    /// migration). Kept for its callers.
    pub fn migrate(&self) {}

    async fn policies(&self, tx: &mut dyn RecordTx) -> Result<Vec<PolicyRec>> {
        ROW_POLICIES.rows(tx, &Pk::new()).await
    }

    /// The policy `name` of `object`.
    async fn policy(
        &self,
        tx: &mut dyn RecordTx,
        object: ObjectId,
        name: &str,
    ) -> Result<Option<PolicyRec>> {
        Ok(self
            .policies(tx)
            .await?
            .into_iter()
            .find(|p| p.object_id == object.0 && p.name == name))
    }

    /// Every row: policies by object and name, switches by object.
    ///
    /// # Errors
    /// The store's, or `Internal` for a malformed row.
    pub async fn load(&self, tx: &mut dyn RecordTx) -> Result<RlsRows> {
        let mut rows = self.policies(tx).await?;
        rows.sort_by(|a, b| (a.object_id, &a.name).cmp(&(b.object_id, &b.name)));
        let mut policies = Vec::with_capacity(rows.len());
        for r in rows {
            policies.push(PolicyRow {
                policy_id: r.policy_id,
                object_id: ObjectId(r.object_id),
                name: r.name,
                restrictive: r.mode == "restrictive",
                commands: commands_of(&r.commands),
                grantees: grantees_of(&r.grantees)?,
                using_expr: r.using_expr,
                check_expr: r.check_expr,
                created_by: UserId(r.created_by),
                changed_version: r.changed_version,
                using_mongo: r.using_mongo,
                check_mongo: r.check_mongo,
                stored_exprs: None,
            });
        }
        for p in &mut policies {
            compile_mongo(p);
        }
        let security = ROW_SECURITY
            .rows::<SecurityRec>(tx, &Pk::new())
            .await?
            .into_iter()
            .map(SecurityRow::from)
            .collect();
        Ok(RlsRows { policies, security })
    }

    /// Records a change of `object`'s policies or switches at `version`
    /// (the change's auth version): its write checks are stale until
    /// [`Self::checks_deployed`]. A switch given as `None` keeps its value
    /// (`false` for a new row); an existing row keeps its database.
    ///
    /// # Errors
    /// The store's.
    pub async fn touch(
        &self,
        tx: &mut dyn RecordTx,
        object: ObjectId,
        db: DbId,
        version: u64,
        switch: Option<(Option<bool>, Option<bool>)>,
    ) -> Result<()> {
        let (enabled, forced) = switch.unwrap_or((None, None));
        let pk = security_pk(object);
        let row = match ROW_SECURITY.get::<SecurityRec>(tx, &pk).await? {
            Some(mut r) => {
                r.changed_version = version;
                r.enabled = enabled.unwrap_or(r.enabled);
                r.forced = forced.unwrap_or(r.forced);
                r
            }
            None => SecurityRec {
                object_id: object.0,
                db_id: db.0,
                enabled: enabled.unwrap_or(false),
                forced: forced.unwrap_or(false),
                checks_version: 0,
                changed_version: version,
            },
        };
        ROW_SECURITY.put(tx, &pk, &row).await
    }

    /// Records that `object`'s write checks match `version` (never moving
    /// back; nothing without a row).
    ///
    /// # Errors
    /// The store's.
    pub async fn checks_deployed(
        &self,
        tx: &mut dyn RecordTx,
        object: ObjectId,
        version: u64,
    ) -> Result<()> {
        let pk = security_pk(object);
        if let Some(mut r) = ROW_SECURITY.get::<SecurityRec>(tx, &pk).await?
            && version > r.checks_version
        {
            r.checks_version = version;
            ROW_SECURITY.put(tx, &pk, &r).await?;
        }
        Ok(())
    }

    /// Adds a policy (its id from the `row_policies` counter); `false` if
    /// the table has one of that name.
    ///
    /// # Errors
    /// The store's; 1406 for a name over 64 characters or an expression
    /// over 65535 bytes; 4025 for a MongoDB form that isn't JSON.
    pub async fn insert(
        &self,
        tx: &mut dyn RecordTx,
        p: &NewPolicy<'_>,
        version: u64,
    ) -> Result<bool> {
        check_policy_texts(Some(p.name), p.using_expr, p.check_expr)?;
        check_json("row_policies.using_mongo", p.using_mongo)?;
        check_json("row_policies.check_mongo", p.check_mongo)?;
        if self.policy(tx, p.object, p.name).await?.is_some() {
            return Ok(false);
        }
        let id = records::next_ids(tx, POLICY_COUNTER, 1).await?;
        let id = u32::try_from(id).map_err(|_| SprigError::internal("policy ids exhausted"))?;
        let row = PolicyRec {
            policy_id: id,
            object_id: p.object.0,
            name: p.name.to_owned(),
            mode: if p.restrictive {
                "restrictive"
            } else {
                "permissive"
            }
            .to_owned(),
            commands: commands_text(p.commands),
            grantees: grantees_json(p.grantees),
            element: 0,
            using_expr: p.using_expr.map(str::to_owned),
            check_expr: p.check_expr.map(str::to_owned),
            using_mongo: p.using_mongo.map(str::to_owned),
            check_mongo: p.check_mongo.map(str::to_owned),
            created_by: p.by.0,
            changed_version: version,
        };
        ROW_POLICIES.put(tx, &policy_pk(id), &row).await?;
        Ok(true)
    }

    /// Writes `new` over `old` when it differs; whether it did (MariaDB
    /// counted only rows an `UPDATE` changed).
    async fn rewrite(
        &self,
        tx: &mut dyn RecordTx,
        old: &PolicyRec,
        new: &PolicyRec,
    ) -> Result<bool> {
        if new == old {
            return Ok(false);
        }
        ROW_POLICIES.put(tx, &policy_pk(new.policy_id), new).await?;
        Ok(true)
    }

    /// Changes a policy's grantees and expressions (`None` keeps one; a new
    /// expression drops the MongoDB form it came from); `false` if there is
    /// no such policy (or the change changes nothing).
    ///
    /// # Errors
    /// The store's; 1406 for an expression over 65535 bytes.
    #[allow(clippy::too_many_arguments)]
    pub async fn alter(
        &self,
        tx: &mut dyn RecordTx,
        object: ObjectId,
        name: &str,
        grantees: Option<&[Grantee]>,
        using_expr: Option<&str>,
        check_expr: Option<&str>,
        version: u64,
    ) -> Result<bool> {
        let Some(old) = self.policy(tx, object, name).await? else {
            return Ok(false);
        };
        check_policy_texts(None, using_expr, check_expr)?;
        let mut new = old.clone();
        if let Some(g) = grantees {
            new.grantees = grantees_json(g);
        }
        if let Some(u) = using_expr {
            new.using_mongo = None;
            new.using_expr = Some(u.to_owned());
        }
        if let Some(c) = check_expr {
            new.check_mongo = None;
            new.check_expr = Some(c.to_owned());
        }
        new.changed_version = version;
        self.rewrite(tx, &old, &new).await
    }

    /// Rewrites policy `p`'s row with the SQL its MongoDB forms compile to
    /// now ([`PolicyRow::stored_exprs`] holds what the row had), at auth
    /// version `version`, keeping the forms. `false` when the row no longer
    /// holds that text (another gateway rewrote it, or it changed): a
    /// no-op, so running it twice is harmless.
    ///
    /// # Errors
    /// The store's; 1406 for an expression over 65535 bytes.
    pub async fn recompiled(
        &self,
        tx: &mut dyn RecordTx,
        p: &PolicyRow,
        version: u64,
    ) -> Result<bool> {
        let Some((old_using, old_check)) = &p.stored_exprs else {
            return Ok(false);
        };
        let Some(old) = ROW_POLICIES
            .get::<PolicyRec>(tx, &policy_pk(p.policy_id))
            .await?
        else {
            return Ok(false);
        };
        let holds = old.using_expr == *old_using
            && old.check_expr == *old_check
            && old.using_mongo == p.using_mongo
            && old.check_mongo == p.check_mongo;
        if !holds {
            return Ok(false);
        }
        check_policy_texts(None, p.using_expr.as_deref(), p.check_expr.as_deref())?;
        let mut new = old.clone();
        new.using_expr.clone_from(&p.using_expr);
        new.check_expr.clone_from(&p.check_expr);
        new.changed_version = version;
        self.rewrite(tx, &old, &new).await
    }

    /// Renames a policy; `Ok(None)` if it doesn't exist (or the rename
    /// changes nothing), `Ok(Some(false))` if the new name is taken.
    ///
    /// # Errors
    /// The store's; 1406 for a name over 64 characters.
    pub async fn rename(
        &self,
        tx: &mut dyn RecordTx,
        object: ObjectId,
        name: &str,
        to: &str,
        version: u64,
    ) -> Result<Option<bool>> {
        let Some(old) = self.policy(tx, object, name).await? else {
            return Ok(None);
        };
        check_policy_texts(Some(to), None, None)?;
        let mut new = old.clone();
        new.name = to.to_owned();
        new.changed_version = version;
        if new == old {
            return Ok(None);
        }
        let taken = self
            .policies(tx)
            .await?
            .iter()
            .any(|p| p.policy_id != old.policy_id && p.object_id == object.0 && p.name == to);
        if taken {
            return Ok(Some(false));
        }
        self.rewrite(tx, &old, &new).await?;
        Ok(Some(true))
    }

    /// Drops a policy; `false` if it doesn't exist.
    ///
    /// # Errors
    /// The store's.
    pub async fn delete(
        &self,
        tx: &mut dyn RecordTx,
        object: ObjectId,
        name: &str,
    ) -> Result<bool> {
        let Some(p) = self.policy(tx, object, name).await? else {
            return Ok(false);
        };
        ROW_POLICIES.delete(tx, &policy_pk(p.policy_id)).await?;
        Ok(true)
    }

    /// Forgets everything of dropped objects (PostgreSQL drops a table's
    /// policies with it).
    ///
    /// # Errors
    /// The store's.
    pub async fn forget_objects(&self, tx: &mut dyn RecordTx, objects: &[ObjectId]) -> Result<()> {
        for o in objects {
            for p in self.policies(tx).await? {
                if p.object_id == o.0 {
                    ROW_POLICIES.delete(tx, &policy_pk(p.policy_id)).await?;
                }
            }
            ROW_SECURITY.delete(tx, &security_pk(*o)).await?;
        }
        Ok(())
    }
}

/// The function policy views read the session's context through
/// (`sprig_sql::rls::views::CTX_FUNCTION`).
pub const CTX_FUNCTION: &str = "__sprig_rls_ctx";

/// The prefixes of a key-value namespace's element tables
/// (`sprig_sql::rls::triggers::KV_ELEMENT_PREFIXES`): their policy views
/// apply the key table's policies.
pub const KV_ELEMENT_PREFIXES: [&str; 2] = ["__sprig_ke_", "__sprig_kz_"];

/// The policy view of table `table` (object `object`;
/// `sprig_sql::rls::views::view_name`): an updatable view of the rows the
/// session's `SELECT` policies show.
#[must_use]
pub fn policy_view(table: &str, object: ObjectId) -> String {
    if table.chars().count() <= 52 {
        format!("__sprig_rls_{table}")
    } else {
        let head: String = table.chars().take(40).collect();
        format!("__sprig_rls_{head}~{}", object.0)
    }
}

/// The policy view of table `table` with every column, invisible ones too
/// (`sprig_sql::rls::views::hidden_view_name`): tables with
/// invisible columns have it next to [`policy_view`].
#[must_use]
pub fn policy_view_hidden(table: &str, object: ObjectId) -> String {
    if table.chars().count() < 52 {
        format!("__sprig_rlsh_{table}")
    } else {
        let head: String = table.chars().take(39).collect();
        format!("__sprig_rlsh_{head}~{}", object.0)
    }
}

/// Tenant `root` and every tenant below it, sorted, from the global
/// tier's directory: the `tenants/<id>` records, whose `path` lists each
/// tenant's ancestors. What `SPRIG_TENANT_IN_SUBTREE` and
/// `SPRIG_TENANT_MANAGED` read for a user of `root`, in the gateway and
/// for worker-run code alike.
///
/// # Errors
/// The directory's.
pub async fn directory_subtree(global: &dyn sprig_meta::MetaStore, root: u64) -> Result<Vec<u64>> {
    use sprig_meta::{ListOpts, Record, Versioned};
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Entry {
        #[serde(default)]
        path: String,
    }
    impl Versioned for Entry {
        const V: u32 = 1;
    }
    let prefix = global.tier().key("tenants/")?;
    let mark = format!("/{root}/");
    let mut out = vec![root];
    let mut opts = ListOpts::default();
    loop {
        let page = global.list(&prefix, opts.clone()).await?;
        for kv in &page.kvs {
            let key = kv.key.to_string();
            let Some(id) = key.rsplit('/').next().and_then(|x| x.parse::<u64>().ok()) else {
                continue;
            };
            if id == root {
                continue;
            }
            if let Ok(r) = Record::<Entry>::decode(&kv.value)
                && r.body.path.contains(&mark)
            {
                out.push(id);
            }
        }
        if !page.more {
            break;
        }
        opts.at = Some(page.revision);
        opts.after = page.kvs.last().map(|kv| kv.key.clone());
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

/// Compiles a stored MongoDB form (relaxed extended JSON) to the SQL of
/// a policy: `None` for a form that can't be compiled.
pub type MongoCompiler = fn(&str) -> Option<String>;

fn mongo_compiler() -> &'static std::sync::OnceLock<MongoCompiler> {
    static C: std::sync::OnceLock<MongoCompiler> = std::sync::OnceLock::new();
    &C
}

/// Sets the compiler of stored MongoDB forms for this process (the
/// document engine's translator; the first call wins). With one set, every
/// policy loaded from the catalog that has a MongoDB form gets the SQL the
/// form compiles to now, so a translator fix reaches policies created
/// before it in the rewrite, change filters and MariaDB's checks alike;
/// the stored text is kept in [`PolicyRow::stored_exprs`] until the row is
/// rewritten ([`RlsStore::recompiled`]). A form that no longer compiles
/// hides every row (`FALSE`).
pub fn set_mongo_compiler(f: MongoCompiler) {
    let _ = mongo_compiler().set(f);
}

/// [`set_mongo_compiler`]'s step for one loaded row.
fn compile_mongo(p: &mut PolicyRow) {
    let Some(f) = mongo_compiler().get() else {
        return;
    };
    if p.using_mongo.is_none() && p.check_mongo.is_none() {
        return;
    }
    let now = |m: &Option<String>, stored: &Option<String>| match m {
        Some(m) => Some(f(m).unwrap_or_else(|| "FALSE".to_owned())),
        None => stored.clone(),
    };
    let using = now(&p.using_mongo, &p.using_expr);
    let check = now(&p.check_mongo, &p.check_expr);
    if using == p.using_expr && check == p.check_expr {
        return;
    }
    let old_using = std::mem::replace(&mut p.using_expr, using);
    let old_check = std::mem::replace(&mut p.check_expr, check);
    p.stored_exprs = Some((old_using, old_check));
}

/// `sprig-auth`'s row-level security catalog module.
#[derive(Debug, Clone, Copy, Default)]
pub struct RlsExtension;

#[async_trait::async_trait]
impl CatalogExtension for RlsExtension {
    fn module(&self) -> &'static str {
        MODULE
    }

    fn migrations(&self) -> &'static [Migration] {
        RLS_MIGRATIONS
    }

    fn versioned(&self) -> Option<VersionKind> {
        Some(VersionKind::Auth)
    }

    async fn load(
        &self,
        tx: &mut SnapshotTx<'_>,
        _since: Option<u64>,
        _prev: Option<&Arc<dyn ExtState>>,
    ) -> Result<Arc<dyn ExtState>> {
        Ok(Arc::new(load_state(tx.records()?).await?))
    }
}

/// The tenant's [`RlsState`] from its catalog records (every policy and
/// switch).
///
/// # Errors
/// The store's, or `Internal` for a malformed row.
pub async fn load_state(tx: &mut dyn RecordTx) -> Result<RlsState> {
    Ok(RlsState::new(RlsStore::new().load(tx).await?))
}

/// `prev` as an [`RlsState`], for tests.
#[must_use]
pub fn downcast(prev: &Arc<dyn ExtState>) -> Option<&RlsState> {
    let any: &dyn Any = &**prev;
    any.downcast_ref::<RlsState>()
}

#[cfg(test)]
mod store_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn pol(
        id: u32,
        restrictive: bool,
        cmds: u8,
        g: Vec<Grantee>,
        u: Option<&str>,
        c: Option<&str>,
    ) -> PolicyRow {
        PolicyRow {
            policy_id: id,
            object_id: ObjectId(9),
            name: format!("p{id}"),
            restrictive,
            commands: cmds,
            grantees: g,
            using_expr: u.map(str::to_owned),
            check_expr: c.map(str::to_owned),
            using_mongo: None,
            check_mongo: None,
            created_by: UserId(1),
            changed_version: 1,
            stored_exprs: None,
        }
    }

    #[test]
    fn mongo_forms_compile_again_when_loaded() {
        set_mongo_compiler(|m| (m == r#"{"a":1}"#).then(|| "new_a".to_owned()));
        let mongo = |u: Option<&str>, c: Option<&str>, m: Option<&str>, mc: Option<&str>| {
            let mut p = pol(1, false, cmd::SELECT, vec![], u, c);
            p.using_mongo = m.map(str::to_owned);
            p.check_mongo = mc.map(str::to_owned);
            compile_mongo(&mut p);
            p
        };
        // Stored before a translator fix: the new SQL, the old kept.
        let p = mongo(Some("old_a"), None, Some(r#"{"a":1}"#), None);
        assert_eq!(p.using_expr.as_deref(), Some("new_a"));
        assert_eq!(p.stored_exprs, Some((Some("old_a".into()), None)));
        // Already current: nothing to rewrite.
        let p = mongo(Some("new_a"), None, Some(r#"{"a":1}"#), None);
        assert_eq!(p.stored_exprs, None);
        // A form that doesn't compile any more hides every row.
        let p = mongo(Some("old_b"), Some("chk"), Some(r#"{"b":1}"#), None);
        assert_eq!(p.using_expr.as_deref(), Some("FALSE"));
        assert_eq!(p.check_expr.as_deref(), Some("chk"));
        // SQL-only policies are left alone.
        let p = mongo(Some("x = 1"), None, None, None);
        assert_eq!(
            (p.using_expr.as_deref(), p.stored_exprs),
            (Some("x = 1"), None)
        );
        let st = RlsState::new(RlsRows {
            policies: vec![
                mongo(Some("old_a"), None, Some(r#"{"a":1}"#), None),
                mongo(Some("x = 1"), None, None, None),
            ],
            security: Vec::new(),
        });
        assert_eq!(st.recompiled().count(), 1);
    }

    fn exprs<'a>(c: &Combination<'a>) -> Vec<&'a str> {
        c.permissive.iter().map(|x| x.expr).collect()
    }

    #[test]
    fn combinations_follow_postgresql() {
        let table = TableRls {
            object: ObjectId(9),
            db: DbId(1),
            policies: vec![
                pol(1, false, cmd::SELECT | cmd::UPDATE, vec![], Some("a"), None),
                pol(2, false, 15, vec![], None, Some("w")),
                pol(3, true, 15, vec![], Some("r"), None),
                pol(4, false, cmd::INSERT, vec![], None, Some("i")),
            ],
            checks_current: true,
            checks_deployed: true,
        };
        let select = table.combination(cmd::SELECT, Clause::Using);
        assert_eq!(exprs(&select), vec!["a"]);
        assert_eq!(select.restrictive.len(), 1);
        assert_eq!(
            exprs(&table.combination(cmd::INSERT, Clause::Check)),
            vec!["w", "i"]
        );
        assert_eq!(
            exprs(&table.combination(cmd::UPDATE, Clause::Check)),
            vec!["a", "w"]
        );
        assert!(
            table
                .combination(cmd::DELETE, Clause::Using)
                .permissive
                .is_empty()
        );
    }

    #[test]
    fn grantees_round_trip() {
        let g = vec![Grantee::User(UserId(7)), Grantee::Role(RoleId(3))];
        assert_eq!(grantees_of(&grantees_json(&g)).unwrap(), g);
        assert!(grantees_of("[]").unwrap().is_empty());
        assert_eq!(commands_of("select,delete"), cmd::SELECT | cmd::DELETE);
        assert_eq!(commands_text(15), "select,insert,update,delete");
        let p = pol(1, false, 1, vec![Grantee::Role(RoleId(3))], Some("a"), None);
        assert!(p.applies_to(UserId(5), &[RoleId(3)]));
        assert!(!p.applies_to(UserId(5), &[RoleId(4)]));
    }
}
