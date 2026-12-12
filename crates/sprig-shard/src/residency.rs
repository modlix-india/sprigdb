//! The per-unit residency check (N3 M18 step 2, LLD 26 build step 4,
//! SE2101): whether a replica of a tenant's units may live in a data
//! centre.
//!
//! ```text
//! unit_allows(tenant, dc):
//!   tenant 0 (data no tenant owns), or no directory entry   -> allowed
//!   the entry's residency.allowed_dcs absent                -> allowed
//!   else                                                    -> dc in allowed_dcs
//!   (a residency block whose allowed_dcs is missing or malformed allows
//!    nothing: fails closed, as HomeEntry::allowed_dcs does)
//! ```
//!
//! One function, read wherever a replica is placed: the first placement of
//! a tenant's unit (controller `tenants`), re-replication, the balancer,
//! replica moves, the read copies' reconciler, the standby loop (N3 M18
//! step 3), and a joining node, which refuses a replica (voter, learner or
//! standby) its tenant doesn't allow in its DC (39507 in its log,
//! `sprig_node_residency_refusals_total`). The answer for a tenant is kept
//! for [`FRESH_FOR`]; when the global tier can't be read, the last answer
//! seen stands (as for logins), and with none the read's error is returned
//! (the caller places nothing now). [`unit_allows_cached`] answers from
//! memory only, for a node's Raft thread.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_common::Result;
use sprig_common::ids::TenantId;
use sprig_meta::MetaStore;

use crate::home;

/// How long an answer read from the directory is used before it is read
/// again.
pub const FRESH_FOR: Duration = Duration::from_secs(10);

/// What is known of one tenant's residency.
#[derive(Debug, Clone)]
struct Known {
    /// Its allowed DCs; `None`: no residency (or no entry).
    allowed: Option<BTreeSet<String>>,
    /// When it was read.
    at: Instant,
}

static CACHE: Mutex<Option<HashMap<u64, Known>>> = Mutex::new(None);

/// The rule: whether residency `allowed` (`None`: no residency) lets a
/// replica live in `dc`.
#[must_use]
pub fn allows(allowed: Option<&BTreeSet<String>>, dc: &str) -> bool {
    allowed.is_none_or(|a| a.contains(dc))
}

/// The per-unit residency check: whether a replica of `tenant`'s units
/// (voter, read copy or standby) may live in DC `dc`, from its directory
/// entry in `global` (module docs).
///
/// # Errors
/// The global tier's, when it can't be read and nothing was read before.
pub async fn unit_allows(global: &dyn MetaStore, tenant: u64, dc: &str) -> Result<bool> {
    if tenant == 0 {
        return Ok(true);
    }
    let cached = known(tenant);
    if let Some(k) = &cached
        && k.at.elapsed() < FRESH_FOR
    {
        return Ok(allows(k.allowed.as_ref(), dc));
    }
    match refresh(global, tenant).await {
        Ok(allowed) => Ok(allows(allowed.as_ref(), dc)),
        Err(e) => match cached {
            Some(k) => Ok(allows(k.allowed.as_ref(), dc)),
            None => Err(e),
        },
    }
}

/// [`unit_allows`] from memory only: `None` when `tenant`'s residency was
/// never read here (call [`refresh`]). A stale answer stands until a
/// refresh replaces it.
#[must_use]
pub fn unit_allows_cached(tenant: u64, dc: &str) -> Option<bool> {
    if tenant == 0 {
        return Some(true);
    }
    known(tenant).map(|k| allows(k.allowed.as_ref(), dc))
}

/// Whether `tenant`'s cached answer is missing or older than
/// [`FRESH_FOR`].
#[must_use]
pub fn refresh_due(tenant: u64) -> bool {
    tenant != 0 && known(tenant).is_none_or(|k| k.at.elapsed() >= FRESH_FOR)
}

/// Reads `tenant`'s allowed DCs from its directory entry into the cache.
/// Returns them (`None`: no residency, or no entry).
///
/// # Errors
/// The global tier's; internal for a bad entry.
pub async fn refresh(global: &dyn MetaStore, tenant: u64) -> Result<Option<BTreeSet<String>>> {
    let allowed = home::read_home(global, TenantId(tenant))
        .await?
        .and_then(|e| e.allowed_dcs())
        .map(|set| set.iter().map(ToString::to_string).collect::<BTreeSet<_>>());
    remember(tenant, allowed.clone());
    Ok(allowed)
}

/// Records `tenant`'s allowed DCs as read now (also for tests).
pub fn remember(tenant: u64, allowed: Option<BTreeSet<String>>) {
    let mut g = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    let m = g.get_or_insert_with(HashMap::new);
    if m.len() > 100_000 {
        m.retain(|_, k| k.at.elapsed() < FRESH_FOR);
    }
    m.insert(
        tenant,
        Known {
            allowed,
            at: Instant::now(),
        },
    );
}

fn known(tenant: u64) -> Option<Known> {
    CACHE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|m| m.get(&tenant).cloned())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::sync::Arc;

    use sprig_meta::{MemStore, Op, Tier, Txn};

    use super::*;

    async fn entry(global: &dyn MetaStore, tenant: u64, residency: Option<serde_json::Value>) {
        let mut body = serde_json::json!({
            "v": 1,
            "tenant_id": tenant,
            "name": format!("t{tenant}"),
            "home_dc": "dc-a",
            "epoch": 1,
            "state": "active",
        });
        if let Some(r) = residency {
            body["residency"] = r;
        }
        global
            .txn(Txn {
                when: Vec::new(),
                then: vec![Op::Put {
                    key: home::directory_key(TenantId(tenant)).unwrap(),
                    value: serde_json::to_vec(&body).unwrap(),
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_unit_lives_only_in_its_tenants_allowed_dcs() {
        let g: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Global));
        // No residency: anywhere.
        entry(g.as_ref(), 9_001, None).await;
        assert!(unit_allows(g.as_ref(), 9_001, "dc-a").await.unwrap());
        assert!(unit_allows(g.as_ref(), 9_001, "dc-z").await.unwrap());
        // Residency: its allowed DCs only.
        entry(
            g.as_ref(),
            9_002,
            Some(serde_json::json!({"allowed_dcs": ["dc-a", "dc-b"]})),
        )
        .await;
        assert!(unit_allows(g.as_ref(), 9_002, "dc-b").await.unwrap());
        assert!(!unit_allows(g.as_ref(), 9_002, "dc-c").await.unwrap());
        // A residency block without its list allows nothing (fail closed).
        entry(g.as_ref(), 9_003, Some(serde_json::json!({"policy": "x"}))).await;
        assert!(!unit_allows(g.as_ref(), 9_003, "dc-a").await.unwrap());
        // No entry (being created, or gone) and tenant 0: allowed.
        assert!(unit_allows(g.as_ref(), 9_004, "dc-q").await.unwrap());
        assert!(unit_allows(g.as_ref(), 0, "dc-q").await.unwrap());
        // From memory: what was read; unknown tenants are None.
        assert_eq!(unit_allows_cached(9_002, "dc-c"), Some(false));
        assert_eq!(unit_allows_cached(9_002, "dc-a"), Some(true));
        assert_eq!(unit_allows_cached(9_005, "dc-a"), None);
        assert!(refresh_due(9_005) && !refresh_due(9_002) && !refresh_due(0));
        // A changed policy is read after FRESH_FOR; until then the cached
        // answer stands.
        entry(
            g.as_ref(),
            9_002,
            Some(serde_json::json!({"allowed_dcs": ["dc-c"]})),
        )
        .await;
        assert!(!unit_allows(g.as_ref(), 9_002, "dc-c").await.unwrap());
        refresh(g.as_ref(), 9_002).await.unwrap();
        assert!(unit_allows(g.as_ref(), 9_002, "dc-c").await.unwrap());
        assert!(!unit_allows(g.as_ref(), 9_002, "dc-a").await.unwrap());
    }
}
