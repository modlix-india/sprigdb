//! MongoDB's `shardCollection` on collections stored on the engine (N2 M15
//! step 3a, SE1649).
//!
//! ```text
//! shardCollection "db.coll", key K (on admin):
//!   K = {_id: "hashed"}, or {_id: 1} (taken as hashed, said in the reply)
//!   1 checks as MongoDB's (admin only, namespace, key shape, unique with a
//!     hashed key, collation simple), then SprigDB's own: a key on other
//!     fields is refused until a shard-key layout exists (39662)
//!   2 under the store's DDL lock: the collection (made when absent, as
//!     MongoDB does), refused when a view (166), capped (72), or holding
//!     index files (a text, Atlas search or vector search index: 20); then
//!     the split starts (ops::splits::presplit_start: the collection's
//!     object leaves the tenant's unit for `numInitialChunks` shard units,
//!     2 to 4, default 4)
//!   3 the lock released, the cutover awaited (up to 30 s; past it the
//!     collection is served meanwhile and the split goes on)
//! ```
//!
//! The engine places each of the collection's entries by the hash of its
//! whole key (a document is `P,0|keyenc(_id)`, so documents spread by
//! `_id`; an index entry by its own key, as a SQL index entry is), and
//! every read and write of the store goes through that placement, so the
//! store itself doesn't change. Index files (full text, vectors) are kept
//! beside the tenant's unit and don't follow shards yet: a collection with
//! one can't be sharded, and a sharded collection can't get one
//! ([`index_files_check`], under the same lock).

use std::sync::Arc;

use bson::{Bson, Document, doc};
use sprig_auth::authz::Action;
use sprig_common::SprigError;
use sprig_doc::docstore::{DocStore, Name};
use sprig_proto_mongo::errors::{MongoError, code};

use super::commands::owner;
use super::conn::Conn;

/// Shard units a collection is split into when `numInitialChunks` names
/// none (the split route's most).
const DEFAULT_WAYS: u64 = 4;

/// MongoDB's code for a missing required field.
const IDL_FAILED_TO_PARSE: i32 = 40414;
/// MongoDB's code for a view in the way.
const COMMAND_NOT_SUPPORTED_ON_VIEW: i32 = 166;

fn mongo(e: &SprigError) -> MongoError {
    let c = match e.kind {
        sprig_common::ErrorKind::Sprig(c) => i32::from(c.number()),
        _ => code::INTERNAL_ERROR,
    };
    MongoError::new(c, e.message.clone())
}

/// A shard key: `{_id: "hashed"}` (`true`) or `{_id: 1}` (`false`).
///
/// # Errors
/// MongoDB's for a malformed key; 39662 for a key SprigDB can't place by.
fn parse_key(body: &Document) -> Result<bool, MongoError> {
    let key = match body.get("key") {
        None => {
            return Err(MongoError::new(
                IDL_FAILED_TO_PARSE,
                "BSON field '.key' is missing but a required field",
            ));
        }
        Some(Bson::Document(k)) => k,
        Some(_) => {
            return Err(MongoError::new(
                code::BAD_VALUE,
                "the shard key must be an object",
            ));
        }
    };
    if key.is_empty() {
        return Err(MongoError::new(code::BAD_VALUE, "Shard key is empty"));
    }
    let mut hashed = false;
    for (f, v) in key {
        let ok = match v {
            Bson::String(s) if s == "hashed" => {
                hashed = true;
                true
            }
            v => sprig_doc::filter::as_i64(v) == Some(1),
        };
        if !ok {
            return Err(MongoError::new(
                code::BAD_VALUE,
                format!(
                    "Shard key {key} numerical fields must be set to a value of 1 (ascending). \
                     Failed to parse field {f}"
                ),
            ));
        }
    }
    if key.len() != 1 || !key.contains_key("_id") {
        return Err(MongoError::new(
            code::SPRIG_DOC_FEATURE_UNSUPPORTED,
            format!(
                "SprigDB shards a collection by _id only for now: use the key {{_id: \"hashed\"}} \
                 (the shard key {key} needs a shard-key layout, not built yet)"
            ),
        ));
    }
    Ok(hashed)
}

/// MongoDB's checks of a `shardCollection` request: its namespace and
/// whether the key is hashed.
///
/// # Errors
/// MongoDB's refusals (13, 73, 72, 2, 40414) and SprigDB's (39662).
fn request(body: &Document, db: &str) -> Result<(String, bool), MongoError> {
    if db != "admin" {
        return Err(MongoError::new(
            code::UNAUTHORIZED,
            "shardCollection may only be run against the admin database.",
        ));
    }
    let ns = body
        .get_str("shardCollection")
        .map_err(|_| MongoError::new(code::BAD_VALUE, "shardCollection needs a namespace"))?
        .to_owned();
    if !ns
        .split_once('.')
        .is_some_and(|(d, c)| !d.is_empty() && !c.is_empty())
    {
        return Err(MongoError::new(
            code::INVALID_NAMESPACE,
            format!("Invalid namespace specified '{ns}'"),
        ));
    }
    let hashed = parse_key(body)?;
    if hashed && body.get_bool("unique") == Ok(true) {
        return Err(MongoError::new(
            code::INVALID_OPTIONS,
            "Hashed shard keys cannot be declared unique. It's possible to ensure uniqueness on \
             the hashed field by declaring an additional (non-hashed) unique index on the field.",
        ));
    }
    if let Ok(col) = body.get_document("collation")
        && col.get_str("locale") != Ok("simple")
    {
        return Err(MongoError::new(
            code::BAD_VALUE,
            format!(
                "The collation for shardCollection must be {{locale: 'simple'}}, but found: {col}"
            ),
        ));
    }
    Ok((ns, hashed))
}

/// `shardCollection` (see the module docs).
///
/// # Errors
/// MongoDB's refusals, SprigDB's (39662, 20), and the split's (the node
/// doesn't lead the tenant's unit, a schema change holds the collection).
pub(super) async fn shard_collection(
    c: &mut Conn,
    body: &Document,
    db: &str,
) -> Result<Document, MongoError> {
    let (ns, hashed) = request(body, db)?;
    let Some((cdb, coll)) = ns.split_once('.') else {
        return Err(MongoError::new(
            code::INVALID_NAMESPACE,
            "Invalid namespace",
        ));
    };
    let tenant = owner(c).tenant;
    if !super::engine::on_engine(c, cdb)? {
        return Err(MongoError::new(
            code::ILLEGAL_OPERATION,
            format!("can't shard collection '{ns}': database '{cdb}' isn't one of the tenant's"),
        ));
    }
    let allowed = c
        .sql()?
        .holds_privilege_on(Action::Alter, cdb, Some(coll))
        .unwrap_or(false);
    if !allowed {
        return Err(MongoError::new(
            code::UNAUTHORIZED,
            format!("not authorized on admin to execute command {{ shardCollection: \"{ns}\" }}"),
        ));
    }
    let ways = body
        .get("numInitialChunks")
        .and_then(sprig_doc::filter::as_i64)
        .map_or(DEFAULT_WAYS, |n| u64::try_from(n).unwrap_or(0).clamp(2, 4));
    let Some(s) = super::engine::store() else {
        return Err(MongoError::new(
            code::INTERNAL_ERROR,
            "this database is stored on the SprigDB engine, which failed to start on this node; see the node's log",
        ));
    };
    let e = crate::node_engine::engine().map_err(|e| mongo(&e))?;
    let name = Name::new(cdb, coll);
    let object = {
        let _g = s.ddl_guard(tenant).await;
        let c = collection(&s, tenant, &name).await?;
        shardable(&ns, &c)?;
        let object = c.space.object;
        // Sharded already (or being split): MongoDB answers ok for the
        // same key, and every key here is taken as hashed.
        if !crate::ops::splits::sharded_or_splitting(&e, tenant, object) {
            crate::ops::splits::presplit_start(tenant, object, ways)
                .await
                .map_err(|e| mongo(&e))?;
        }
        object
    };
    crate::ops::splits::cutover_wait(tenant, object, ways)
        .await
        .map_err(|e| mongo(&e))?;
    let mut reply = doc! {"collectionsharded": &ns};
    if !hashed {
        reply.insert(
            "note",
            "SprigDB places documents by a hash of _id: the ranged key {_id: 1} is taken as {_id: \"hashed\"}",
        );
    }
    reply.insert("ok", 1.0);
    Ok(reply)
}

/// Whether collection `c` (namespace `ns`) can be sharded: not a view, not
/// capped, and without index files.
///
/// # Errors
/// 166 for a view, 72 for a capped collection, 20 for index files.
fn shardable(ns: &str, c: &sprig_doc::docstore::Coll) -> Result<(), MongoError> {
    if c.meta.view().is_some() {
        return Err(MongoError::new(
            COMMAND_NOT_SUPPORTED_ON_VIEW,
            format!(
                "Cannot shard collection '{ns}' because a view already exists with the same namespace"
            ),
        ));
    }
    if c.meta.options.get_bool("capped") == Ok(true) {
        return Err(MongoError::new(
            code::INVALID_OPTIONS,
            "can't shard a capped collection",
        ));
    }
    if c.meta.text.is_some() || !c.meta.fts.is_empty() || !c.meta.search_indexes.is_empty() {
        return Err(MongoError::new(
            code::ILLEGAL_OPERATION,
            format!(
                "can't shard collection '{ns}': it has a text, search or vector search index, \
                 whose files SprigDB keeps beside the tenant's unit and doesn't move into shards \
                 yet; drop those indexes first"
            ),
        ));
    }
    Ok(())
}

/// Collection `name`, made when absent (as MongoDB's `shardCollection`
/// makes it). The DDL lock is held.
async fn collection(
    s: &Arc<DocStore>,
    tenant: u64,
    name: &Name,
) -> Result<Arc<sprig_doc::docstore::Coll>, MongoError> {
    if let Some(c) = s.coll(tenant, name)? {
        return Ok(c);
    }
    if let Some(c) = s.create_locked(tenant, name, Document::new()).await? {
        return Ok(c);
    }
    s.coll(tenant, name)?
        .ok_or_else(|| MongoError::new(code::INTERNAL_ERROR, "collection vanished"))
}

/// The store's check before a collection gets index files: refused
/// (20 `IllegalOperation`) for a collection split into shard units or being
/// split (SE1649), whose index files wouldn't follow its shards.
///
/// # Errors
/// That refusal.
pub(super) fn index_files_check(tenant: u64, object: u32) -> Result<(), MongoError> {
    let Ok(e) = crate::node_engine::engine() else {
        return Ok(());
    };
    if crate::ops::splits::sharded_or_splitting(&e, tenant, object) {
        return Err(MongoError::new(
            code::ILLEGAL_OPERATION,
            "this collection is sharded: SprigDB keeps text, search and vector search index \
             files beside the tenant's unit and doesn't spread them over shards yet, so a sharded \
             collection can't have one",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_keys_on_id_only() {
        assert_eq!(parse_key(&doc! {"key": {"_id": "hashed"}}).ok(), Some(true));
        assert_eq!(parse_key(&doc! {"key": {"_id": 1}}).ok(), Some(false));
        assert_eq!(parse_key(&doc! {"key": {"_id": 1.0}}).ok(), Some(false));
        assert_eq!(parse_key(&doc! {"key": {"_id": 1i64}}).ok(), Some(false));
        for (body, code) in [
            (doc! {}, IDL_FAILED_TO_PARSE),
            (doc! {"key": {}}, code::BAD_VALUE),
            (doc! {"key": {"_id": -1}}, code::BAD_VALUE),
            (doc! {"key": {"_id": "text"}}, code::BAD_VALUE),
            (
                doc! {"key": {"a": "hashed"}},
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
            ),
            (
                doc! {"key": {"_id": 1, "a": 1}},
                code::SPRIG_DOC_FEATURE_UNSUPPORTED,
            ),
        ] {
            let e = parse_key(&body).expect_err("refused");
            assert_eq!(e.code, code, "{body}: {e:?}");
        }
    }
}
