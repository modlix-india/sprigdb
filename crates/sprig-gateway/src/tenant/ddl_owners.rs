//! Whose DDL jobs are abandoned.
//!
//! Every DDL job's intent row names the engine running it,
//! `gateway:<dc>@<process token>.<n>` for a gateway's
//! ([`sprig_catalog::ddl::DdlEngine::owner_id`]). A gateway process keeps
//! `gateway-processes/<token>` in its DC's tier under its registration
//! lease ([`crate::registry::PROCESS_PREFIX`]). A DDL that waits for a
//! target another gateway's job holds asks `GatewayOwners::gone`: once
//! that process's key has gone (it stopped, crashed or restarted, so its
//! lease ran out) and the job is older than [`MIN_AGE`], the job is
//! resolved at once instead of after `catalog.stuck_state_minutes`.
//!
//! A job this gateway's own engine abandons (the client hung up or ran
//! `KILL QUERY` during the statement, or its outcome was unknown) is
//! resolved by the next DDL that waits for it, and by the controller's
//! reconciler. The engine's janitor gets no executor here
//! ([`CtlExecutors`]): it reached a tenant's MariaDB cluster, which no
//! tenant has.
//!
//! [`MIN_AGE`] covers a live gateway whose lease lapsed for a moment
//! (its key comes back when it registers again): a job that young is
//! never taken from its owner. Owners of another form (the controller's
//! engine, rows written before) are never gone here.

use std::sync::Arc;
use std::time::Duration;

use sprig_catalog::MariaBackend;
use sprig_catalog::ddl::{DdlEngine, DdlExecutor, JobExecutors};
use sprig_common::ids::{DcId, TenantId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::MetaStore;

/// A job younger than this is never treated as abandoned by another
/// process: several registration leases (`gateway.lease_ttl_seconds`, 10).
pub const MIN_AGE: Duration = sprig_catalog::ddl::OWNER_MIN_AGE;

/// The label of a gateway's DDL engine in `dc`.
#[must_use]
pub fn label(dc: &DcId) -> String {
    sprig_catalog::ddl::gateway_label(dc)
}

/// `engine` as this gateway's: its jobs name the gateway's process, and
/// another gateway's abandoned jobs are found through `dc_store`.
#[must_use]
pub fn owned(
    engine: DdlEngine<MariaBackend>,
    dc: &DcId,
    dc_store: &Arc<dyn MetaStore>,
) -> DdlEngine<MariaBackend> {
    engine
        .with_owner(
            &label(dc),
            Some(Arc::new(GatewayOwners::new(Arc::clone(dc_store)))),
        )
        .with_janitor(Arc::new(CtlExecutors))
}

/// [`OwnerCheck`](sprig_catalog::ddl::OwnerCheck) over the gateways'
/// process keys; shared with the controller's catalog reconciler
/// (`sprig_catalog::ddl::ProcessOwners`).
pub use sprig_catalog::ddl::ProcessOwners as GatewayOwners;

/// The DDL engine's janitor's executors ([`JobExecutors`]): none, as no
/// tenant has a MariaDB cluster (before, a pool to the `engine-only`
/// placeholder, which never connected).
#[derive(Debug, Clone, Copy, Default)]
pub struct CtlExecutors;

#[async_trait::async_trait]
impl JobExecutors for CtlExecutors {
    async fn executor(&self, tenant: TenantId) -> Result<Arc<dyn DdlExecutor>> {
        Err(SprigError::new(
            SprigCode::NotOnEngine,
            format!("tenant {tenant} has no MariaDB cluster for the DDL janitor"),
        ))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::registry::PROCESS_PREFIX;
    use sprig_catalog::ddl::OwnerCheck;
    use sprig_meta::{MemStore, Op, Tier, Txn};

    #[tokio::test]
    async fn a_gateway_process_is_gone_once_its_key_is() {
        let dc = DcId::new("dc-a").unwrap();
        let store: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Dc(dc.clone())));
        let owners = GatewayOwners::new(Arc::clone(&store));
        let live = format!("{}@livetoken.1", label(&dc));
        let dead = format!("{}@deadtoken.1", label(&dc));
        let key = store
            .tier()
            .key(&format!("{PROCESS_PREFIX}livetoken"))
            .unwrap();
        store
            .txn(Txn {
                then: vec![Op::Put {
                    key,
                    value: b"gw-1".to_vec(),
                    lease: None,
                }],
                ..Txn::default()
            })
            .await
            .unwrap();
        let old = MIN_AGE + Duration::from_secs(1);
        assert!(!owners.gone(&live, old).await, "its key is there");
        assert!(owners.gone(&dead, old).await, "no key: gone");
        assert!(
            !owners.gone(&dead, Duration::from_secs(5)).await,
            "too young to take"
        );
        assert!(!owners.gone("engine@x.1", old).await, "not a gateway");
        assert!(!owners.gone("gateway:dc-a", old).await, "no process");
    }
}
