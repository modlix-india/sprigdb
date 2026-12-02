//! `KeyValue` API namespaces on the engine as catalog objects (P8 slice
//! 2b): the namespace directory (`sprig_redis_engine::kvdir`) stays the
//! truth; the catalog follows it, as it follows the document store's
//! collections (`mongo::collcat`).
//!
//! ```text
//! an active namespace `ns` of database db, object NAMESPACE_BASE + i
//!   → five catalog objects, kind kv_namespace, namespace relation:
//!     ns, ns__hash, ns__list, ns__set, ns__zset, object ids
//!     0x9400_0000 + 8i + 0..4 (the ids its SQL tables read under)
//!   a name another relation holds          → no object for that name (the
//!                                            relation comes first in SQL)
//! when   a namespace is made or finishes its move (http::kv::engine), a
//!        call finds it without its objects (namespaces made before this),
//!        a GRANT or policy statement names one the catalog lacks
//! names  held while the objects exist: CREATE TABLE / VIEW / SEQUENCE of
//!        one answers 1050, DDL naming one 1347; a new namespace whose name
//!        a relation holds answers 1050
//! drop   DROP DATABASE drops the objects with the database's; then the
//!        database's directory entries and their objects' keys are purged
//!        ([`database_dropped`]), with any left by a purge cut short
//! ```
//!
//! The key table's object is what grants and row-level security policies
//! attach to; the element relations follow its policies (`tenant::rls`).
//!
//! Redis databases (SE1190) get the same five objects, in the SQL database
//! that holds them (`redis.logical_database`), under the ids their SQL
//! tables read under (`engine::redistable`):
//!
//! ```text
//! Redis database n → db<n>, db<n>__hash, __list, __set, __zset, kind
//!   kv_namespace, object ids 0x9000_0000 + 8n + 0..4 (n < 1024, so below
//!   the namespaces' 0x9400_0000; tables' and views' ids count up from 1,
//!   collections' are 0x4D00_0000 + n, queues' 0xA..., streams' 0xB...,
//!   temporary tables' 0xC...)
//! when   a GRANT or policy statement names one ([`ensure_named`]); the
//!        Redis data itself needs no step (its keys never move)
//! names  as above while the objects exist; a relation that held the name
//!        first keeps it (no object for that name)
//! drop   DROP DATABASE of their SQL database drops the objects and their
//!        policies, never the Redis keys; the objects come back at the next
//!        statement naming one
//! ```

use std::sync::Arc;
use std::time::SystemTime;

use sprig_catalog::ddl::{DdlTx, database_key, object_key};
use sprig_catalog::store::{DbState, Namespace, ObjectFlags, ObjectKind, ObjectRow, ObjectState};
use sprig_catalog::version::VersionKind;
use sprig_catalog::{Freshness, TenantCatalog};
use sprig_common::ids::{DbId, ObjectId, TenantId};
use sprig_common::{Result, SprigError};
use sprig_redis_engine::kvdir;

use crate::tenant::TenantServices;

/// Where namespaces' SQL tables are numbered (`engine::redistable`).
pub(crate) const NAMESPACE_TABLES: u64 = 0x9400_0000;

/// Where Redis databases' SQL tables (and catalog objects) are numbered:
/// database `n`'s relation `rel` is `REDIS_TABLES + 8n + rel`.
pub(crate) const REDIS_TABLES: u64 = 0x9000_0000;

/// The most Redis databases a tenant has (`redis.databases`' bound).
pub(crate) const REDIS_DATABASES: u32 = 1024;

/// A namespace's relations: (number, name suffix).
pub(crate) const RELS: [(u64, &str); 5] = [
    (0, ""),
    (1, "__hash"),
    (2, "__list"),
    (3, "__set"),
    (4, "__zset"),
];

/// The catalog object id (and SQL table id) of relation `rel` of namespace
/// object `object`; `None` for another object.
#[must_use]
pub(crate) fn object_id(object: u32, rel: u64) -> Option<ObjectId> {
    let i = u64::from(object.checked_sub(kvdir::NAMESPACE_BASE)?);
    kvdir::is_namespace(object).then_some(ObjectId(NAMESPACE_TABLES + (i << 3) + rel))
}

/// The namespace object and relation number of catalog object `id`;
/// `None` when it isn't a namespace's.
#[must_use]
pub(crate) fn namespace_of(id: ObjectId) -> Option<(u32, u64)> {
    let off = id.0.checked_sub(NAMESPACE_TABLES)?;
    let rel = off & 7;
    if rel > 4 {
        return None;
    }
    let object = kvdir::NAMESPACE_BASE.checked_add(u32::try_from(off >> 3).ok()?)?;
    kvdir::is_namespace(object).then_some((object, rel))
}

/// The catalog object id (and SQL table id) of relation `rel` of Redis
/// database `n`.
#[must_use]
pub(crate) fn redis_id(n: u32, rel: u64) -> ObjectId {
    ObjectId(REDIS_TABLES + (u64::from(n) << 3) + rel)
}

/// The Redis database and relation number of catalog object `id`; `None`
/// when it isn't a Redis database's.
#[must_use]
pub(crate) fn redis_of(id: ObjectId) -> Option<(u32, u64)> {
    let off = id.0.checked_sub(REDIS_TABLES)?;
    let rel = off & 7;
    let n = u32::try_from(off >> 3).ok()?;
    (rel <= 4 && n < REDIS_DATABASES).then_some((n, rel))
}

/// The key table's object of a namespace's or Redis database's relation
/// object `id`, when `id` is one of theirs.
#[must_use]
pub(crate) fn key_object(id: ObjectId) -> Option<ObjectId> {
    if let Some((n, _)) = redis_of(id) {
        return Some(redis_id(n, 0));
    }
    let (object, _) = namespace_of(id)?;
    object_id(object, 0)
}

/// Whether `id` is a relation of a namespace or of a Redis database (its
/// catalog object, when there is one, takes grants and policies).
#[must_use]
pub(crate) fn is_kv_relation(id: ObjectId) -> bool {
    redis_of(id).is_some() || namespace_of(id).is_some()
}

fn live<'a>(cat: &'a TenantCatalog, db: DbId, key: &str) -> Option<&'a Arc<ObjectRow>> {
    cat.object(db, Namespace::Relation, key)
        .filter(|o| o.state != ObjectState::Dropped)
}

/// Whether a relation other than a namespace's holds `name` in database
/// `db` (a new namespace of that name is refused).
#[must_use]
pub(crate) fn name_taken(cat: &TenantCatalog, db: DbId, name: &str, lctn: bool) -> bool {
    live(cat, db, &object_key(ObjectKind::Table, name, lctn))
        .is_some_and(|o| o.kind != ObjectKind::KvNamespace)
}

/// The rows that give namespace `name` (object `object`) of database `db`
/// its catalog objects: those it lacks whose name no other relation holds.
#[must_use]
pub(crate) fn plan(
    cat: &TenantCatalog,
    db: DbId,
    name: &str,
    object: u32,
    lctn: bool,
) -> Vec<ObjectRow> {
    plan_ids(cat, db, name, lctn, |rel| object_id(object, rel))
}

/// The rows that give Redis database `n` its catalog objects in SQL
/// database `db` (its home): those it lacks whose name no other relation
/// holds.
#[must_use]
pub(crate) fn plan_redis(cat: &TenantCatalog, db: DbId, n: u32, lctn: bool) -> Vec<ObjectRow> {
    if n >= REDIS_DATABASES {
        return Vec::new();
    }
    plan_ids(cat, db, &format!("db{n}"), lctn, |rel| {
        Some(redis_id(n, rel))
    })
}

fn plan_ids(
    cat: &TenantCatalog,
    db: DbId,
    name: &str,
    lctn: bool,
    id_of: impl Fn(u64) -> Option<ObjectId>,
) -> Vec<ObjectRow> {
    let mut out = Vec::new();
    for (rel, suffix) in RELS {
        let Some(id) = id_of(rel) else {
            continue;
        };
        if cat
            .objects
            .get(id)
            .is_some_and(|o| o.state == ObjectState::Active && o.db_id == db)
        {
            continue;
        }
        let n = format!("{name}{suffix}");
        let key = object_key(ObjectKind::KvNamespace, &n, lctn);
        if live(cat, db, &key).is_some_and(|o| o.object_id != id) {
            continue;
        }
        out.push(ObjectRow {
            object_id: id,
            db_id: db,
            namespace: Namespace::Relation,
            name: n,
            name_key: key,
            kind: ObjectKind::KvNamespace,
            parent_id: None,
            state: ObjectState::Active,
            schema_version: 1,
            flags: ObjectFlags::empty(),
            pending_job_id: None,
            created_at: SystemTime::now(),
            changed_version: 0,
        });
    }
    out
}

/// Writes `rows` as one versioned catalog change; its version.
async fn apply(svc: &TenantServices, tenant: TenantId, rows: &[ObjectRow]) -> Result<u64> {
    let mut ch = svc.catalog.change(tenant, VersionKind::Catalog).await?;
    let version = ch.version();
    let r = async {
        let tx = ch.tx();
        for row in rows {
            let row = ObjectRow {
                changed_version: version,
                ..row.clone()
            };
            if DdlTx::object(tx, row.object_id).await?.is_some() {
                DdlTx::update_object(tx, &row).await?;
            } else {
                DdlTx::insert_object(tx, &row).await?;
            }
        }
        Ok::<(), SprigError>(())
    }
    .await;
    if let Err(e) = r {
        let _ = ch.rollback().await;
        return Err(e);
    }
    ch.commit().await
}

/// Whether `tenant`'s relation names compare without case.
fn lctn(svc: &TenantServices, cat: &TenantCatalog) -> bool {
    crate::mongo::collcat::lctn(svc, cat)
}

/// Gives namespace `name` (object `object`) of database `db` its catalog
/// objects (see the module docs); the catalog version that has them, when
/// it changed anything.
///
/// # Errors
/// The catalog's.
pub(crate) async fn ensure(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: DbId,
    name: &str,
    object: u32,
) -> Result<Option<u64>> {
    ensure_rows(svc, tenant, db, name, |cat, lctn| {
        plan(cat, db, name, object, lctn)
    })
    .await
}

/// Gives Redis database `n` its catalog objects in SQL database `db` (see
/// the module docs); the catalog version that has them, when it changed
/// anything.
///
/// # Errors
/// The catalog's.
pub(crate) async fn ensure_redis(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: DbId,
    n: u32,
) -> Result<Option<u64>> {
    ensure_rows(svc, tenant, db, &format!("db{n}"), |cat, lctn| {
        plan_redis(cat, db, n, lctn)
    })
    .await
}

async fn ensure_rows(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: DbId,
    name: &str,
    rows_of: impl Fn(&TenantCatalog, bool) -> Vec<ObjectRow>,
) -> Result<Option<u64>> {
    let mut last = None;
    for _ in 0..3 {
        let cat = svc.cache.get(tenant, Freshness::Latest).await?;
        if cat
            .databases
            .get(db)
            .is_none_or(|d| d.state != DbState::Active)
        {
            return Ok(None);
        }
        let rows = rows_of(&cat, lctn(svc, &cat));
        if rows.is_empty() {
            return Ok(None);
        }
        match apply(svc, tenant, &rows).await {
            Ok(v) => {
                tracing::debug!(tenant = %tenant, namespace = name, objects = rows.len(), version = v,
                    "a key-value namespace's catalog objects added");
                let _ = svc
                    .cache
                    .get(tenant, Freshness::Cached { min_version: v })
                    .await;
                return Ok(Some(v));
            }
            // Another node's change came first: plan again on its result.
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| SprigError::internal("namespace objects not written")))
}

/// Whether namespace object `object` has its key table's catalog object.
#[must_use]
pub(crate) fn has_objects(cat: &TenantCatalog, object: u32) -> bool {
    object_id(object, 0)
        .and_then(|id| cat.objects.get(id))
        .is_some_and(|o| o.state == ObjectState::Active)
}

/// When `db.name` names no relation in `cat` but an active namespace (or
/// one of its relations) of the session's tenant: its catalog objects
/// added first (a `GRANT` or policy statement is about to name it), and
/// the newest snapshot. `None`: nothing to do.
///
/// # Errors
/// The catalog's; the engine's.
pub(crate) async fn ensure_named(
    ts: &crate::tenant::session::TenantSession,
    cat: &TenantCatalog,
    db: &str,
    name: &str,
) -> Result<Option<Arc<TenantCatalog>>> {
    let lctn = ts.lower_case_table_names();
    let Some(d) = cat
        .database(&database_key(db, lctn))
        .filter(|d| d.state == DbState::Active)
    else {
        return Ok(None);
    };
    if live(cat, d.db_id, &object_key(ObjectKind::Table, name, lctn)).is_some() {
        return Ok(None);
    }
    // A Redis database's relation, in the Redis databases' SQL home
    // (SE1190).
    if let Some((n, _)) = crate::engine::redistable::redis_named(db, name, lctn) {
        let svc = Arc::clone(ts.services());
        let t = ts.tenant;
        return Ok(match ensure_redis(&svc, t, d.db_id, n).await? {
            Some(_) => Some(svc.cache.get(t, Freshness::Latest).await?),
            None => None,
        });
    }
    let Some(backend) = crate::redis::engine::node_backend() else {
        return Ok(None);
    };
    let fold = |n: &str| {
        if lctn {
            n.to_ascii_lowercase()
        } else {
            n.to_owned()
        }
    };
    let t = ts.tenant;
    let unit = backend.walled(t.0);
    let probe = fold(name);
    for (_, suffix) in RELS {
        let Some(base) = probe.strip_suffix(suffix).filter(|b| !b.is_empty()) else {
            continue;
        };
        let rec = kvdir::get(&*unit, t.0, u64::from(d.db_id.0), base)
            .await
            .map_err(|e| sprig_redis_engine::db::store_error(&e, false))?;
        if let Some(r) = rec.filter(|r| r.phase == kvdir::Phase::Active) {
            let svc = Arc::clone(ts.services());
            ensure(&svc, t, d.db_id, base, r.object).await?;
            return Ok(Some(svc.cache.get(t, Freshness::Latest).await?));
        }
    }
    Ok(None)
}

/// After `DROP DATABASE` of database `db` published: its namespaces'
/// directory entries and their objects' keys are purged on the tenant's
/// unit, with those of any database the catalog no longer has (a purge cut
/// short before). The namespaces purged.
///
/// # Errors
/// The engine's; the catalog's.
pub(crate) async fn database_dropped(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: DbId,
) -> Result<usize> {
    let Some(backend) = crate::redis::engine::node_backend() else {
        return Ok(0);
    };
    let store =
        |e: &sprig_redis_engine::store::StoreError| sprig_redis_engine::db::store_error(e, false);
    let unit = backend.walled(tenant.0);
    let cat = svc.cache.get(tenant, Freshness::Latest).await?;
    let gone = |d: u64| {
        d == u64::from(db.0)
            || !u32::try_from(d).is_ok_and(|d| {
                cat.databases
                    .get(DbId(d))
                    .is_some_and(|r| r.state != DbState::Dropped)
            })
    };
    let entries = kvdir::list(&*unit, tenant.0, None)
        .await
        .map_err(|e| store(&e))?;
    let mut n = 0;
    for (d, name, _) in entries.into_iter().filter(|(d, _, _)| gone(*d)) {
        let objects = kvdir::purge(&*unit, tenant.0, d, &name)
            .await
            .map_err(|e| store(&e))?;
        for o in objects {
            backend.forget_namespace(tenant.0, o);
        }
        n += 1;
        tracing::info!(tenant = %tenant, db = d, namespace = %name,
            "DROP DATABASE: a key-value namespace's keys and directory entry purged");
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_map_both_ways() {
        let o = kvdir::NAMESPACE_BASE + 3;
        let k = object_id(o, 0).unwrap();
        assert_eq!(k, ObjectId(NAMESPACE_TABLES + 24));
        assert_eq!(namespace_of(k), Some((o, 0)));
        let z = object_id(o, 4).unwrap();
        assert_eq!(namespace_of(z), Some((o, 4)));
        assert_eq!(key_object(z), Some(k));
        assert_eq!(namespace_of(ObjectId(NAMESPACE_TABLES + 24 + 5)), None);
        assert_eq!(namespace_of(ObjectId(7)), None);
        assert_eq!(object_id(kvdir::DIR_OBJECT, 0), None);
        assert_eq!(object_id(5, 0), None);
    }

    #[test]
    fn redis_ids_map_both_ways_and_stay_apart() {
        let k = redis_id(3, 0);
        assert_eq!(k, ObjectId(REDIS_TABLES + 24));
        assert_eq!(redis_of(k), Some((3, 0)));
        assert_eq!(redis_of(redis_id(3, 4)), Some((3, 4)));
        assert_eq!(key_object(redis_id(3, 2)), Some(k));
        assert_eq!(redis_of(ObjectId(REDIS_TABLES + 24 + 5)), None);
        // The last Redis database's last relation sits below the first
        // namespace's, and no namespace id reads as a Redis one.
        let last = redis_id(REDIS_DATABASES - 1, 4);
        assert!(last.0 < NAMESPACE_TABLES);
        assert_eq!(redis_of(ObjectId(last.0 + 4)), None);
        let first_ns = object_id(kvdir::NAMESPACE_BASE, 0).unwrap();
        assert_eq!(redis_of(first_ns), None);
        assert_eq!(namespace_of(k), None);
        assert!(is_kv_relation(k) && is_kv_relation(first_ns));
        assert!(!is_kv_relation(ObjectId(7)));
        // Collections', queues', streams' and temporary tables' ranges.
        for other in [0x4D00_0001_u64, 0xA000_0001, 0xB000_0001, 0xC000_0001] {
            assert!(!is_kv_relation(ObjectId(other)), "{other:#x}");
        }
    }
}
