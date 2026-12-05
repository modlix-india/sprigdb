//! Materialized copies and asynchronous orphaning across tenants.
//!
//! A materialized edge keeps the rows its parent shares in a **copy**, a
//! table `__sprig_ih_<object id>` in the child's physical schema, next to
//! the child's object:
//!
//! ```text
//! <the child's columns; the key NOT NULL, the rest NULL>,
//! _sprig_share  share id of an edge inside the tenant; 0 = the edge from the parent tenant
//! _sprig_live   FALSE: a tombstone
//! _sprig_src_v  epoch << 32 | unix seconds of the write (the guard)
//! PRIMARY KEY (<key>, _sprig_share)
//! ```
//!
//! and its state in `__sprig_ih_state` in the same schema (one row per
//! copy: `seeding` or `serving`, the object and share versions it was
//! seeded for, and when the worker last had nothing left to apply). Reads
//! use a copy only while it is `serving` at the current versions
//! ([`CopyStates::ready`]); otherwise they read through, so a copy being
//! seeded is never read half-filled.
//!
//! The copies of a **family** (a tenant tree, named by its root tenant)
//! are kept by the gateway that hosts the family's engine databases
//! (`sprig-gateway`'s `inherit_copies`), from the engine's change log; this
//! module holds what that pass and the reads share: the copy tables, the
//! family's edges ([`load_family`]), and the statements that read a
//! source's view and write a copy ([`source_select`], [`upsert_sql`],
//! [`tombstone_sql`]). Every write recomputes the source's current state,
//! read after the change's commit, and each write is guarded by
//! `_sprig_src_v`, so an older write never overwrites a newer one and
//! tombstones keep a removed row from coming back. (The copy worker's
//! maintainer over MariaDB connections went with the MariaDB backend,
//! SE1748.)
//!
//! Orphaning across tenants doesn't know why a record left the parent's
//! view. It orphans an override when the record no longer exists above
//! (deleted, hidden, or an orphan reset), and only hides it when the
//! record is merely filtered out, as a filter change should.
//! The override keeps the values stored when it was written; only the
//! `keep` policy is applied.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;

use sprig_catalog::TenantCatalog;
use sprig_common::ids::{ObjectId, TenantId};
use sprig_common::{Result, SprigError};
use sprig_sql::lex::LexOptions;

use crate::handover::Handover;
use crate::model::{InheritState, InheritableObject, MergeMode, ROOT_SPACE, SpaceId};
use crate::plan::{AllowAll, Ctx, Limits, physical_schema, state_of, tenant_edge};
use crate::view::{ViewSql, q};

/// The copy state table in each physical schema holding copies.
pub const STATE_TABLE: &str = "__sprig_ih_state";

/// The share key of the edge from the parent tenant.
pub const UPSTREAM: u64 = 0;

/// The copy table of an object.
#[must_use]
pub fn copy_table(object: ObjectId) -> String {
    format!("__sprig_ih_{}", object.0)
}

/// Which copy: the child tenant, the child's object and the share key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CopyKey {
    /// The child tenant (whose schema holds the copy).
    pub tenant: TenantId,
    /// The child's object.
    pub object: ObjectId,
    /// The share id inside the tenant, or [`UPSTREAM`].
    pub share: u64,
}

/// A copy's state row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyInfo {
    /// `serving` (else `seeding`).
    pub serving: bool,
    /// The child object's version it was seeded for.
    pub object_version: u64,
    /// The share's version it was seeded for.
    pub share_version: u64,
    /// When the worker last had nothing left to apply (ms since the epoch).
    pub caught_up_ms: u64,
    /// When it was seeded (ms).
    pub seeded_ms: u64,
    /// When it became its subscribers' source in change streams
    /// ([`crate::handover`]).
    pub handover: Handover,
}

/// The copies a statement may read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CopyStates(pub HashMap<CopyKey, CopyInfo>);

impl CopyStates {
    /// The copy when it is serving at these versions.
    #[must_use]
    pub fn ready(&self, k: CopyKey, object_version: u64, share_version: u64) -> Option<&CopyInfo> {
        self.0.get(&k).filter(|i| {
            i.serving && i.object_version == object_version && i.share_version == share_version
        })
    }

    /// Whether nothing is known.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// `CREATE TABLE` of a copy in `schema`: `cols` are the child's columns
/// (name, `COLUMN_TYPE`, collation), `key` its identity key.
#[must_use]
pub fn copy_ddl(
    schema: &str,
    object: ObjectId,
    key: &[String],
    cols: &[(String, String, Option<String>)],
) -> String {
    let mut out = format!(
        "CREATE TABLE IF NOT EXISTS {}.{} (",
        q(schema),
        q(&copy_table(object))
    );
    for (name, ty, coll) in cols {
        let is_key = key.iter().any(|k| k.eq_ignore_ascii_case(name));
        let _ = write!(
            out,
            "{} {ty}{} {}, ",
            q(name),
            coll.as_deref()
                .map(|c| format!(" COLLATE {c}"))
                .unwrap_or_default(),
            if is_key { "NOT NULL" } else { "NULL" }
        );
    }
    let _ = write!(
        out,
        "`_sprig_share` BIGINT UNSIGNED NOT NULL, `_sprig_live` BOOLEAN NOT NULL, \
         `_sprig_src_v` BIGINT UNSIGNED NOT NULL, PRIMARY KEY ({}, `_sprig_share`)) ENGINE=InnoDB",
        key.iter().map(|k| q(k)).collect::<Vec<_>>().join(", ")
    );
    out
}

/// The rows of a copy a merged view reads: the table, and the condition
/// selecting live rows of `share` passing the share's current filter
/// (narrowing applies before the worker cleans up).
#[must_use]
pub fn read_sql(
    prefix: &str,
    object: ObjectId,
    share: u64,
    filter: Option<&str>,
) -> (String, String) {
    (
        format!("{prefix}{}", q(&copy_table(object))),
        format!(
            "`_sprig_share` = {share} AND `_sprig_live`{}",
            filter.map(|f| format!(" AND ({f})")).unwrap_or_default()
        ),
    )
}

/// The physical schemas of `cat` whose objects have a materialized edge
/// into them (from this tenant's shares or the parent tenant's).
#[must_use]
pub fn copy_schemas(
    cat: &TenantCatalog,
    parent: Option<&TenantCatalog>,
    lctn: bool,
) -> Vec<String> {
    let Some(state) = state_of(cat) else {
        return Vec::new();
    };
    let mut out = BTreeSet::new();
    for o in state.objects() {
        let Some(db) = cat.databases.get(o.db).map(|d| d.name.clone()) else {
            continue;
        };
        let own = state
            .shares_of(o.object_id)
            .any(|s| s.mode == MergeMode::Materialized);
        let up = parent.is_some_and(|p| {
            tenant_edge(p, cat, &db, &o.table, lctn)
                .ok()
                .flatten()
                .is_some_and(|u| u.share.mode == MergeMode::Materialized)
        });
        if (own || up)
            && let Ok(s) = physical_schema(cat, &db, lctn)
        {
            out.insert(s);
        }
    }
    out.into_iter().collect()
}

/// What a copy pass needs from its process.
#[async_trait::async_trait]
pub trait CopyEnv: Send + Sync {
    /// The tenants of the family under `root` (root included), parents
    /// before children.
    ///
    /// # Errors
    /// The directory's.
    async fn family(&self, root: TenantId) -> Result<Vec<TenantId>>;

    /// `tenant`'s catalog, read from its writer now.
    ///
    /// # Errors
    /// The catalog's.
    async fn catalog(&self, tenant: TenantId) -> Result<Arc<TenantCatalog>>;

    /// Milliseconds since the Unix epoch.
    fn now_ms(&self) -> u64;
}

/// One copy the family keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyEdge {
    /// Which copy.
    pub key: CopyKey,
    /// The object's logical database.
    pub db_name: String,
    /// The object's name.
    pub table: String,
    /// The child's physical schema (where the copy lives).
    pub child_schema: String,
    /// The child object's identity key.
    pub child_key: Vec<String>,
    /// The tenant whose view is copied.
    pub source_tenant: TenantId,
    /// The space whose view is copied.
    pub source_space: SpaceId,
    /// The share's filter.
    pub filter: Option<String>,
    /// The child's columns, and whether the edge shares each.
    pub columns: Vec<(String, bool)>,
    /// The child object's version.
    pub object_version: u64,
    /// The share's version.
    pub share_version: u64,
    /// Sort order: tenant depth, then the child space's depth.
    pub order: (usize, u16),
}

/// A family's catalogs and copies at one refresh.
#[derive(Debug, Clone, Default)]
pub struct Family {
    /// Tenants, parents first.
    pub tenants: Vec<TenantId>,
    /// Their catalogs.
    pub cats: BTreeMap<TenantId, Arc<TenantCatalog>>,
    /// Each tenant's ancestors in the family, root first.
    pub ancestors: BTreeMap<TenantId, Vec<Arc<TenantCatalog>>>,
    /// The copies, in order.
    pub edges: Vec<CopyEdge>,
}

impl Family {
    /// The depth of `t` in the family.
    #[must_use]
    pub fn depth(&self, t: TenantId) -> usize {
        self.ancestors.get(&t).map_or(0, Vec::len)
    }

    /// Whether `a` is `b` or one of its ancestors.
    #[must_use]
    pub fn at_or_above(&self, a: TenantId, b: TenantId) -> bool {
        a == b
            || self
                .ancestors
                .get(&b)
                .is_some_and(|v| v.iter().any(|c| c.tenant == a))
    }

    /// Whether any tenant of the family inherits across tenants or keeps a
    /// copy (the worker has something to do).
    #[must_use]
    pub fn active(&self) -> bool {
        !self.edges.is_empty() || !self.inheriting_roots().is_empty()
    }

    /// Tenants whose root space receives an object from the parent tenant:
    /// (tenant, db, table), parents first.
    #[must_use]
    pub fn inheriting_roots(&self) -> Vec<(TenantId, String, String)> {
        let mut out = Vec::new();
        for t in &self.tenants {
            let (Some(cat), Some(anc)) = (self.cats.get(t), self.ancestors.get(t)) else {
                continue;
            };
            let (Some(parent), Some(st)) = (anc.last(), state_of(cat)) else {
                continue;
            };
            for o in st.objects() {
                let Some(db) = cat.databases.get(o.db).map(|d| d.name.clone()) else {
                    continue;
                };
                if matches!(tenant_edge(parent, cat, &db, &o.table, false), Ok(Some(_))) {
                    out.push((*t, db, o.table.clone()));
                }
            }
        }
        out
    }

    /// A statement context for `t` (the worker acts as an unrestricted
    /// principal in the root space).
    #[must_use]
    pub fn ctx<'a>(&'a self, t: TenantId, copies: &'a CopyStates) -> Option<Ctx<'a>> {
        static EMPTY: std::sync::OnceLock<InheritState> = std::sync::OnceLock::new();
        let cat = self.cats.get(&t)?;
        Some(Ctx {
            cat,
            state: state_of(cat).unwrap_or_else(|| EMPTY.get_or_init(InheritState::unmigrated)),
            tenant_name: "",
            ancestors: self.ancestors.get(&t).map_or(&[], Vec::as_slice),
            lex: LexOptions::mariadb(),
            lctn: false,
            current_db: None,
            space: ROOT_SPACE,
            user: None,
            limits: Limits::default(),
            privileges: &AllowAll,
            typed: &[],
            from_types: false,
            copies,
        })
    }
}

/// Loads `root`'s family and finds its copies.
///
/// # Errors
/// The directory's and catalogs'.
pub async fn load_family(env: &dyn CopyEnv, root: TenantId) -> Result<Family> {
    let tenants = env.family(root).await?;
    let mut f = Family {
        tenants: tenants.clone(),
        ..Family::default()
    };
    for t in &tenants {
        f.cats.insert(*t, env.catalog(*t).await?);
    }
    for t in &tenants {
        let cat = &f.cats[t];
        let anc: Vec<Arc<TenantCatalog>> = cat
            .ancestry
            .iter()
            .filter_map(|a| f.cats.get(&a.id).cloned())
            .collect();
        f.ancestors.insert(*t, anc);
    }
    let mut edges = Vec::new();
    for t in &tenants {
        let cat = Arc::clone(&f.cats[t]);
        let Some(st) = state_of(&cat) else { continue };
        let depth = f.depth(*t);
        for o in st.objects() {
            let Some(db) = cat.databases.get(o.db).map(|d| d.name.clone()) else {
                continue;
            };
            let Ok(schema) = physical_schema(&cat, &db, false) else {
                continue;
            };
            let mk = |share: u64,
                      source_tenant: TenantId,
                      source_space: SpaceId,
                      filter: Option<String>,
                      shared: &dyn Fn(&str) -> bool,
                      share_version: u64,
                      space_depth: u16| CopyEdge {
                key: CopyKey {
                    tenant: *t,
                    object: o.object_id,
                    share,
                },
                db_name: db.clone(),
                table: o.table.clone(),
                child_schema: schema.clone(),
                child_key: o.key.clone(),
                source_tenant,
                source_space,
                filter,
                columns: o
                    .columns
                    .iter()
                    .map(|c| (c.clone(), o.is_key(c) || shared(c)))
                    .collect(),
                object_version: o.version,
                share_version,
                order: (depth, space_depth),
            };
            // Edges inside the tenant: a share to a space, or to all
            // children of a space that has child spaces (a share to a
            // child tenant is that tenant's edge from its parent, below).
            for sh in st.shares_of(o.object_id).filter(|s| {
                s.mode == MergeMode::Materialized
                    && match s.to {
                        crate::model::ShareTarget::Space(_) => true,
                        crate::model::ShareTarget::AllChildren => !st.children(s.from).is_empty(),
                        crate::model::ShareTarget::Tenant(_) => false,
                    }
            }) {
                let sd = st.space(sh.from, "").map_or(0, |s| s.depth) + 1;
                edges.push(mk(
                    sh.id,
                    *t,
                    sh.from,
                    sh.filter.clone(),
                    &|c| sh.shares_column(o, c),
                    sh.version,
                    sd,
                ));
            }
            if let Some(parent) = f.ancestors[t].last()
                && let Ok(Some(up)) = tenant_edge(parent, &cat, &db, &o.table, false)
                && up.share.mode == MergeMode::Materialized
            {
                let cols = up.columns.clone();
                edges.push(mk(
                    UPSTREAM,
                    parent.tenant,
                    ROOT_SPACE,
                    up.share.filter.clone(),
                    &|c| cols.iter().any(|x| x.eq_ignore_ascii_case(c)),
                    up.share.version,
                    0,
                ));
            }
        }
    }
    edges.sort_by_key(|e| (e.order, e.key));
    f.edges = edges;
    Ok(f)
}

/// A key as SQL literals, one per key column.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct KeyLit(pub Vec<String>);

impl KeyLit {
    /// As a tuple for `IN (...)`: `5` or `(1, 'a')`.
    #[must_use]
    pub fn tuple(&self) -> String {
        if self.0.len() == 1 {
            self.0[0].clone()
        } else {
            format!("({})", self.0.join(", "))
        }
    }
}

/// A key value as a string literal of its text, so a key read from a
/// result set (text) and one from a binlog event (typed) compare equal;
/// MariaDB converts it back for the key's column.
#[must_use]
pub fn key_text(text: Option<&str>) -> String {
    text.map_or_else(|| "NULL".to_owned(), crate::view::lit)
}

/// The statement reading copy `e`'s source rows for `keys` (all when
/// `None`), as the child's columns: the source tenant's merged view of the
/// source space (up to its nearest serving copy, by `copies`), filtered
/// by the share and cut to its columns. A share view on the source's
/// chain must exist (MariaDB) or be known to the engine
/// ([`crate::upstream::engine_lineage`]) when it runs.
///
/// # Errors
/// 39880, 39892; a source object that is gone.
pub fn source_select(
    family: &Family,
    copies: &CopyStates,
    e: &CopyEdge,
    keys: Option<&[KeyLit]>,
) -> Result<String> {
    let ctx = family
        .ctx(e.source_tenant, copies)
        .ok_or_else(|| SprigError::internal("a source outside the family"))?;
    let cat = ctx.cat;
    let src = ctx
        .state
        .objects()
        .find(|o| {
            o.table.eq_ignore_ascii_case(&e.table)
                && cat
                    .databases
                    .get(o.db)
                    .is_some_and(|d| d.name.eq_ignore_ascii_case(&e.db_name))
        })
        .cloned()
        .ok_or_else(|| SprigError::internal("the source object is gone"))?;
    let schema = physical_schema(cat, &e.db_name, false)?;
    let prefix = format!("{}.", q(&schema));
    let chain = ctx.chain(&src, e.source_space, &prefix)?;
    let view = ViewSql {
        o: &src,
        layer: format!("{prefix}{}", q(&src.table)),
        keys: keys.map(|ks| ks.iter().map(KeyLit::tuple).collect()),
        origin: false,
        derived: Vec::new(),
    }
    .view(&chain);
    let cols: Vec<String> = e
        .columns
        .iter()
        .map(|(c, shared)| {
            if *shared && src.column(c).is_some() {
                format!("`__sprig_v`.{}", q(c))
            } else {
                format!("NULL AS {}", q(c))
            }
        })
        .collect();
    Ok(format!(
        "SELECT {} FROM ({view}) AS `__sprig_v` WHERE {}",
        cols.join(", "),
        e.filter
            .as_deref()
            .map_or_else(|| "TRUE".to_owned(), |f| format!("({f})"))
    ))
}

/// The upsert of `rows` (each the child's columns as SQL literals) into
/// copy `e` (`table`, qualified), live, stamped `v`: a row whose stamp is
/// higher keeps its values (the guard).
#[must_use]
pub fn upsert_sql(e: &CopyEdge, table: &str, rows: &[Vec<String>], v: u64) -> String {
    let names: Vec<String> = e.columns.iter().map(|(n, _)| q(n)).collect();
    let sets: Vec<String> = e
        .columns
        .iter()
        .filter(|(n, _)| !e.child_key.iter().any(|k| k.eq_ignore_ascii_case(n)))
        .map(|(n, _)| {
            format!(
                "{c} = IF(VALUES(`_sprig_src_v`) >= `_sprig_src_v`, VALUES({c}), {c})",
                c = q(n)
            )
        })
        .collect();
    let mut sql = format!(
        "INSERT INTO {table} ({}, `_sprig_share`, `_sprig_live`, `_sprig_src_v`) VALUES ",
        names.join(", ")
    );
    for (i, r) in rows.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        let _ = write!(sql, "({}, {}, TRUE, {v})", r.join(", "), e.key.share);
    }
    let _ = write!(
        sql,
        " ON DUPLICATE KEY UPDATE {}{}`_sprig_live` = IF(VALUES(`_sprig_src_v`) >= \
         `_sprig_src_v`, TRUE, `_sprig_live`), `_sprig_src_v` = \
         GREATEST(`_sprig_src_v`, VALUES(`_sprig_src_v`))",
        sets.join(", "),
        if sets.is_empty() { "" } else { ", " }
    );
    sql
}

/// The tombstones of `gone` in copy `e` (`table`, qualified), stamped `v`
/// (guarded as [`upsert_sql`]).
#[must_use]
pub fn tombstone_sql(e: &CopyEdge, table: &str, gone: &[KeyLit], v: u64) -> String {
    let keys: Vec<String> = e.child_key.iter().map(|k| q(k)).collect();
    let mut sql = format!(
        "INSERT INTO {table} ({}, `_sprig_share`, `_sprig_live`, `_sprig_src_v`) VALUES ",
        keys.join(", ")
    );
    for (i, k) in gone.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        let _ = write!(sql, "({}, {}, FALSE, {v})", k.0.join(", "), e.key.share);
    }
    sql.push_str(
        " ON DUPLICATE KEY UPDATE `_sprig_live` = IF(VALUES(`_sprig_src_v`) >= `_sprig_src_v`, \
         FALSE, `_sprig_live`), `_sprig_src_v` = GREATEST(`_sprig_src_v`, \
         VALUES(`_sprig_src_v`))",
    );
    sql
}

/// A child's own columns added to an object it receives through a
/// serving materialized copy: the copy gets the same
/// columns, `NULL` (the parent has no values for them), and its state
/// moves to the object's new version, so reads keep using it instead of
/// failing with 39889 until the worker reseeds (across clusters, read
/// through can't stand in). `added`: the columns the statement added;
/// `before`: the object's version before them. Only the edge from the
/// parent tenant: copies of the tenant's own spaces need the new values
/// and are reseeded as before.
///
/// # Errors
/// The backend's.
pub(crate) async fn keep_serving(
    ctx: &Ctx<'_>,
    r: &mut dyn crate::Runner,
    o: &InheritableObject,
    db_name: &str,
    added: &[String],
    before: u64,
) -> Result<()> {
    if added.is_empty() {
        return Ok(());
    }
    let Some(up) = ctx.up_edge(o)? else {
        return Ok(());
    };
    if up.share.mode != MergeMode::Materialized
        || added.iter().any(|c| up.parent_obj.column(c).is_some())
    {
        return Ok(());
    }
    let key = CopyKey {
        tenant: ctx.cat.tenant,
        object: o.object_id,
        share: UPSTREAM,
    };
    if ctx.copies.ready(key, before, up.share.version).is_none() {
        return Ok(());
    }
    let t = ctx.cat.tenant;
    let schema = physical_schema(ctx.cat, db_name, ctx.lctn)?;
    let text = |v: &Option<Vec<u8>>| {
        v.as_ref()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .unwrap_or_default()
    };
    let lit = |s: &str| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"));
    let cols = r
        .ctl_query(
            t,
            &format!(
                "SELECT COLUMN_NAME, COLUMN_TYPE, COLLATION_NAME FROM information_schema.COLUMNS \
                 WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
                lit(&schema),
                lit(&o.table)
            ),
        )
        .await?;
    let have: Vec<String> = r
        .ctl_query(
            t,
            &format!(
                "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {} AND \
                 TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
                lit(&schema),
                lit(&copy_table(o.object_id))
            ),
        )
        .await?
        .iter()
        .map(|row| text(&row[0]))
        .collect();
    if have.is_empty() {
        return Ok(());
    }
    let mut adds = Vec::new();
    let mut prev: Option<String> = None;
    for row in &cols {
        let name = text(&row[0]);
        if added.iter().any(|a| a.eq_ignore_ascii_case(&name))
            && !have.iter().any(|h| h.eq_ignore_ascii_case(&name))
        {
            let collate = row
                .get(2)
                .and_then(Option::as_ref)
                .map(|c| format!(" COLLATE {}", String::from_utf8_lossy(c)))
                .unwrap_or_default();
            adds.push(format!(
                "ADD COLUMN {} {}{collate} NULL{}",
                q(&name),
                text(&row[1]),
                prev.as_ref()
                    .map_or_else(|| " FIRST".to_owned(), |p| format!(" AFTER {}", q(p)))
            ));
        }
        if have.iter().any(|h| h.eq_ignore_ascii_case(&name))
            || added.iter().any(|a| a.eq_ignore_ascii_case(&name))
        {
            prev = Some(name);
        }
    }
    if !adds.is_empty() {
        let altered = r
            .ctl(&format!(
                "ALTER TABLE {}.{} {}",
                q(&schema),
                q(&copy_table(o.object_id)),
                adds.join(", ")
            ))
            .await;
        match altered {
            Ok(()) => {}
            // The copy worker saw the child's new columns first and is
            // making the copy again (dropped: 1146; made with them: 1060).
            // Its seed brings every column and its own state, so there is
            // nothing left to keep serving, and the statement stands.
            Err(e) if matches!(sprig_catalog::ddl::errno(&e), Some(1146 | 1060)) => {
                tracing::info!(tenant = %t, table = %o.table, error = %e.message,
                    "copy being seeded again; not kept serving");
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    }
    r.ctl(&format!(
        "UPDATE {}.{} SET object_version = {} WHERE object_id = {} AND share_key = {UPSTREAM} \
         AND object_version = {before} AND state = 'serving'",
        q(&schema),
        q(STATE_TABLE),
        before + 1,
        o.object_id.0
    ))
    .await?;
    metrics::counter!("sprig_inherit_copy_kept_serving_total").increment(1);
    tracing::info!(tenant = %t, table = %o.table, columns = ?added, "copy kept serving after own columns");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_tables_and_reads() {
        let ddl = copy_ddl(
            "t1_d1_g1_s1",
            ObjectId(7),
            &["id".into()],
            &[
                ("id".into(), "int(11)".into(), None),
                (
                    "name".into(),
                    "varchar(40)".into(),
                    Some("utf8mb4_uca1400_ai_ci".into()),
                ),
            ],
        );
        assert_eq!(
            ddl,
            "CREATE TABLE IF NOT EXISTS `t1_d1_g1_s1`.`__sprig_ih_7` (`id` int(11) NOT NULL, \
             `name` varchar(40) COLLATE utf8mb4_uca1400_ai_ci NULL, `_sprig_share` BIGINT \
             UNSIGNED NOT NULL, `_sprig_live` BOOLEAN NOT NULL, `_sprig_src_v` BIGINT UNSIGNED \
             NOT NULL, PRIMARY KEY (`id`, `_sprig_share`)) ENGINE=InnoDB"
        );
        let (from, cond) = read_sql("`s`.", ObjectId(7), 0, Some("price < 50"));
        assert_eq!(from, "`s`.`__sprig_ih_7`");
        assert_eq!(
            cond,
            "`_sprig_share` = 0 AND `_sprig_live` AND (price < 50)"
        );
    }

    #[test]
    fn readiness_needs_matching_versions() {
        let k = CopyKey {
            tenant: TenantId(1),
            object: ObjectId(2),
            share: 0,
        };
        let mut s = CopyStates::default();
        s.0.insert(
            k,
            CopyInfo {
                serving: true,
                object_version: 3,
                share_version: 1,
                caught_up_ms: 0,
                seeded_ms: 0,
                handover: Handover::Pending,
            },
        );
        assert!(s.ready(k, 3, 1).is_some());
        assert!(s.ready(k, 4, 1).is_none());
        assert!(s.ready(k, 3, 2).is_none());
        s.0.get_mut(&k).unwrap().serving = false;
        assert!(s.ready(k, 3, 1).is_none());
    }

    #[test]
    fn key_literals() {
        assert_eq!(KeyLit(vec!["5".into()]).tuple(), "5");
        assert_eq!(KeyLit(vec!["1".into(), "'a'".into()]).tuple(), "(1, 'a')");
    }
}
