//! A deleted tenant's cleanup.
//!
//! ```text
//! cleanup(T), state deleting, every step idempotent (a crash resumes):
//! 1. (mover jobs, gone with the MariaDB mover in P3 slice 13)
//! 2. hooks.dropping; drop the databases the catalog still lists through
//!    the DDL path (waiting while they resist)
//! 3. delete the catalog records
//! 4. T's keys in the DC tier:
//!    shardmaps/T/, pins/T, promotions/T, feed/{ownership,subs,checkpoints}/T/,
//!    logic/schedules/T/, mover/shard-locks/T/, inherit-instances/T/,
//!    inherit-xo/T/, doc-acks/T/  (each prefix ends in "/"), doc-publish/T,
//!    and last units/T/ (the unit descriptor: nodes then drop their copies)
//! 5. delete the directory entry and its name
//! ```
//!
//! (The per-cluster sweep of T's MariaDB schemas, accounts and name rows,
//! and the drop of its MariaDB catalog schema, went in P3 slice 6.)

use sprig_catalog::store::DbState;
use sprig_catalog::store::rec::{CoreReader, CoreRecords};
use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::{Cmp, Key, ListOpts, MetaStore, Op, Txn};

/// Most deletes in one transaction.
const DELETE_BATCH: usize = 64;

/// The DC tier's key prefixes holding only `tenant`'s keys. Each ends in
/// `/`, so tenant 3's never covers tenant 30's.
#[must_use]
pub(crate) fn meta_prefixes(tenant: TenantId) -> Vec<String> {
    [
        "shardmaps",
        "feed/ownership",
        "feed/subs",
        "feed/checkpoints",
        "logic/schedules",
        "mover/shard-locks",
        // The tenant's instances of inherited messaging
        // objects, and its cross-tenant outbox schemas.
        "inherit-instances",
        "inherit-xo",
        // Each gateway's acknowledgement of its catalog versions (the DDL
        // barrier's and MongoDB path publication's).
        "doc-acks",
        // Where its engine unit lives: gone last, after its records.
        "units",
    ]
    .iter()
    .map(|p| format!("{p}/{tenant}/"))
    .collect()
}

/// The DC tier's single keys of `tenant`.
#[must_use]
pub(crate) fn meta_keys(tenant: TenantId) -> Vec<String> {
    vec![
        format!("pins/{tenant}"),
        format!("promotions/{tenant}"),
        format!("doc-publish/{tenant}"),
    ]
}

/// Deletes `tenant`'s keys in `store`'s tier ([`meta_prefixes`],
/// [`meta_keys`]) in transactions guarded by `guard`. Returns how many
/// were deleted.
///
/// # Errors
/// 39504 when `guard` fails; the store's errors.
pub(crate) async fn purge_meta(
    store: &dyn MetaStore,
    tenant: TenantId,
    guard: &[Cmp],
) -> Result<usize> {
    let mut keys: Vec<Key> = Vec::new();
    for rel in meta_prefixes(tenant) {
        let prefix = store.tier().key(&rel)?;
        let mut opts = ListOpts::default();
        loop {
            let page = store.list(&prefix, opts.clone()).await?;
            keys.extend(
                page.kvs
                    .iter()
                    .filter(|kv| kv.key.as_str().starts_with(prefix.as_str()))
                    .map(|kv| kv.key.clone()),
            );
            if !page.more {
                break;
            }
            opts.at = Some(page.revision);
            opts.after = page.kvs.last().map(|kv| kv.key.clone());
        }
    }
    for rel in meta_keys(tenant) {
        keys.push(store.tier().key(&rel)?);
    }
    let mut n = 0;
    for batch in keys.chunks(DELETE_BATCH) {
        let r = store
            .txn(Txn {
                when: guard.to_vec(),
                then: batch.iter().cloned().map(Op::Delete).collect(),
                otherwise: Vec::new(),
            })
            .await?;
        if !r.succeeded {
            return Err(SprigError::new(
                SprigCode::NotLeader,
                "this controller no longer leads the DC",
            ));
        }
        n += r
            .results
            .iter()
            .filter(|x| matches!(x, sprig_meta::OpResult::Delete(true)))
            .count();
    }
    Ok(n)
}

/// How many of the tenant's databases aren't dropped (its catalog records,
/// through the engine node).
///
/// # Errors
/// 39070 when the engine node can't be reached.
pub(crate) async fn live_databases(tenant: TenantId) -> Result<u64> {
    CoreReader::new(crate::catalog_records(), tenant)
        .live_databases()
        .await
}

/// Marks every database of the tenant's catalog dropped (the last resort
/// for a deleted tenant, whose catalog goes next and whose schemas are
/// dropped by id), in one record transaction and without a version (no
/// session reads a deleted tenant). Returns how many rows changed.
///
/// # Errors
/// 39070 when the engine node can't be reached.
pub(crate) async fn mark_databases_dropped(tenant: TenantId) -> Result<u64> {
    let records = crate::catalog_records();
    let mut tx = records.begin(tenant).await?;
    let r = async {
        let mut n = 0;
        for d in CoreRecords::databases_since(&mut *tx, None).await? {
            if d.state != DbState::Dropped {
                CoreRecords::set_database_state(
                    &mut *tx,
                    d.db_id,
                    DbState::Dropped,
                    d.changed_version,
                )
                .await?;
                n += 1;
            }
        }
        Ok::<u64, SprigError>(n)
    }
    .await;
    match r {
        Ok(n) => {
            tx.commit().await?;
            Ok(n)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

/// Deletes every catalog record of a deleted tenant (core rows, auth and
/// modules) on the engine node, a batch per record transaction.
///
/// # Errors
/// 39070 when the engine node can't be reached.
pub(crate) async fn delete_catalog_records(tenant: TenantId) -> Result<u64> {
    let records = crate::catalog_records();
    let mut n = 0;
    loop {
        let mut tx = records.begin(tenant).await?;
        let batch = match tx.scan(b"", &[0xFF], 1_000).await {
            Ok(b) => b,
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(e);
            }
        };
        if batch.is_empty() {
            let _ = tx.rollback().await;
            return Ok(n);
        }
        for (k, _) in &batch {
            if let Err(e) = tx.delete(k).await {
                let _ = tx.rollback().await;
                return Err(e);
            }
        }
        tx.commit().await?;
        n += batch.len() as u64;
    }
}

#[cfg(test)]
mod tests;
