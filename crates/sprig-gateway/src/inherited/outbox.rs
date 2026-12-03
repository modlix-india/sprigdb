//! What is left of the cross-tenant outbox: the out ids of the engine's
//! transactional publishes into another tenant ([`new_id`]), and the
//! `DROP DATABASE` check ([`before_drop_database`]). The `__sprig_xo`
//! tables, their sweeper and the forwarding lived in MariaDB shard schemas;
//! on the engine a transactional publish into another tenant is a write of
//! the session's engine transaction (`exec::inherit_msg`), and a broadcast
//! a record of the engine's broadcast log (`exec::inherited_bcast`).

use std::sync::Arc;

use sprig_common::ids::TenantId;
use sprig_common::{Result, SprigCode, SprigError};

use super::catalog;
use crate::tenant::TenantServices;

/// A fresh out id (a UUIDv7: it is also the event id in the destination).
#[must_use]
pub fn new_id() -> [u8; 16] {
    *uuid::Uuid::now_v7().as_bytes()
}

/// 39895 naming the `FOR EACH TENANT` definitions still active in database
/// `db` of `st`'s tenant (at most 10 named, then a count).
///
/// # Errors
/// 39895 when there is any.
pub fn refuse_live_definitions(st: &sprig_inherit::msg::MsgState, db: &str) -> Result<()> {
    let live = st.live_defs_in_db(db);
    if live.is_empty() {
        return Ok(());
    }
    let mut names: Vec<String> = live
        .iter()
        .take(10)
        .map(|d| format!("{} {}.{}", d.kind.as_str(), d.db_name, d.name))
        .collect();
    if live.len() > 10 {
        names.push(format!("and {} more", live.len() - 10));
    }
    Err(SprigError::new(
        SprigCode::InheritedObjectInUse,
        format!(
            "ER_SPRIG_INHERITED_OBJECT_IN_USE: database '{db}' holds {} FOR EACH TENANT \
             definition{} ({}); drop {} first (every member's instance goes with {})",
            live.len(),
            if live.len() == 1 { "" } else { "s" },
            names.join(", "),
            if live.len() == 1 { "it" } else { "them" },
            if live.len() == 1 { "it" } else { "them" },
        ),
    ))
}

/// The `DROP DATABASE` hook: refused (39895) while `FOR EACH TENANT`
/// definitions are active in `db` (every member's instances would go with
/// them, too easily by accident). Nothing to do for a database the tenant
/// doesn't have.
///
/// # Errors
/// 39895; the catalog's.
pub async fn before_drop_database(
    svc: &Arc<TenantServices>,
    tenant: TenantId,
    db: &str,
    lctn: bool,
) -> Result<()> {
    let cat = catalog(svc, tenant).await?;
    let Some(row) = cat.database(&sprig_catalog::ddl::database_key(db, lctn)) else {
        return Ok(());
    };
    refuse_live_definitions(&super::state_of(&cat), &row.name)
}
