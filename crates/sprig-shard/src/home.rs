//! A tenant's home DC: its directory entry (`/sprig/g/tenants/<id>`),
//! read and changed by compare-and-swap.
//!
//! The home DC is the entry's `home_dc`; that DC's tier holds the tenant's
//! map `shardmaps/<tenant>/0` with role `home`. The MariaDB mover's commit
//! of a move between DCs (both DCs' maps and the entry in one transaction)
//! is gone with the mover (SE1710).
//!
//! Directory fields this crate doesn't model are kept: the entry is edited
//! as JSON.

use serde_json::{Map, Value};
use sprig_common::ids::{DcId, TenantId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::{Cmp, Consistency, Key, MetaStore, Op, Revision, Tier, Txn};

/// `tenants/<id>` in the global tier.
///
/// # Errors
/// Internal never in practice.
pub fn directory_key(tenant: TenantId) -> Result<Key> {
    Tier::Global.key(&format!("tenants/{tenant}"))
}

/// What the routing and the move need from a directory entry.
#[derive(Debug, Clone, PartialEq)]
pub struct HomeEntry {
    /// The home DC.
    pub home_dc: DcId,
    /// Raised on every home change.
    pub epoch: u64,
    /// `active`, `migrating`, ...
    pub state: String,
    /// Set by `sprigctl tenant pin`: no move unless unpinned.
    pub pinned_dc: Option<DcId>,
    /// The move in progress, if any.
    pub migration: Option<Value>,
    /// The last finished move, if any.
    pub last_move: Option<Value>,
    /// The whole entry, unknown fields included.
    pub raw: Map<String, Value>,
    /// Its mod revision.
    pub rev: Revision,
}

fn bad(why: &str) -> SprigError {
    SprigError::internal(format!("bad directory entry: {why}"))
}

impl HomeEntry {
    /// Decodes an entry.
    ///
    /// # Errors
    /// Internal for an entry without a home DC or schema version.
    pub fn decode(bytes: &[u8], rev: Revision) -> Result<Self> {
        let raw: Map<String, Value> =
            serde_json::from_slice(bytes).map_err(|e| bad(&e.to_string()))?;
        if raw.get("v").and_then(Value::as_u64) != Some(1) {
            return Err(bad("unknown schema version"));
        }
        let dc = |k: &str| {
            raw.get(k)
                .and_then(Value::as_str)
                .and_then(|s| DcId::new(s).ok())
        };
        let home_dc = dc("home_dc").ok_or_else(|| bad("no home_dc"))?;
        let nonnull = |k: &str| raw.get(k).filter(|v| !v.is_null()).cloned();
        Ok(Self {
            home_dc,
            epoch: raw.get("epoch").and_then(Value::as_u64).unwrap_or(0),
            state: raw
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            pinned_dc: dc("pinned_dc"),
            migration: nonnull("migration"),
            last_move: nonnull("last_move"),
            rev,
            raw,
        })
    }

    /// The entry encoded with `raw`'s changes.
    ///
    /// # Errors
    /// Internal if it can't be encoded.
    pub fn encode(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(&self.raw).map_err(|e| bad(&e.to_string()))
    }

    /// The tenant's allowed DCs: the directory entry's
    /// `residency.allowed_dcs`, resolved from its policy by the
    /// controllers. `None` when the tenant has no residency (it may be
    /// anywhere).
    #[must_use]
    pub fn allowed_dcs(&self) -> Option<std::collections::BTreeSet<DcId>> {
        allowed_dcs(&self.raw)
    }

    /// Whether residency lets the tenant's data be in `dc`.
    #[must_use]
    pub fn residency_allows(&self, dc: &DcId) -> bool {
        self.allowed_dcs().is_none_or(|a| a.contains(dc))
    }

    /// The target DC of the move in progress.
    #[must_use]
    pub fn migration_to(&self) -> Option<DcId> {
        self.migration
            .as_ref()?
            .get("to")?
            .as_str()
            .and_then(|s| DcId::new(s).ok())
    }
}

/// The allowed DCs of a directory entry given as JSON (see
/// [`HomeEntry::allowed_dcs`]). A `residency` block whose `allowed_dcs`
/// is missing or malformed allows nothing: residency fails closed.
#[must_use]
pub fn allowed_dcs(raw: &Map<String, Value>) -> Option<std::collections::BTreeSet<DcId>> {
    let block = raw.get("residency").filter(|v| !v.is_null())?;
    let Some(list) = block.get("allowed_dcs").and_then(Value::as_array) else {
        return Some(std::collections::BTreeSet::new());
    };
    Some(
        list.iter()
            .filter_map(Value::as_str)
            .filter_map(|d| DcId::new(d).ok())
            .collect(),
    )
}

/// Reads `tenant`'s directory entry.
///
/// # Errors
/// The store's errors; internal for a bad entry.
pub async fn read_home(global: &dyn MetaStore, tenant: TenantId) -> Result<Option<HomeEntry>> {
    match global
        .get(&directory_key(tenant)?, Consistency::Linearizable)
        .await?
    {
        Some(kv) => HomeEntry::decode(&kv.value, kv.mod_revision).map(Some),
        None => Ok(None),
    }
}

/// Changes a directory entry with `f` (through [`HomeEntry::raw`]),
/// compare-and-swap on its revision, retrying a few times when it changed
/// meanwhile; returns the entry as written. `f` returns `false` to leave
/// the entry as it is.
///
/// # Errors
/// 39072 if the tenant has no entry; whatever `f` returns; 39070 if the
/// entry kept changing.
pub async fn update_home<F>(global: &dyn MetaStore, tenant: TenantId, mut f: F) -> Result<HomeEntry>
where
    F: FnMut(&mut HomeEntry) -> Result<bool> + Send,
{
    let key = directory_key(tenant)?;
    for _ in 0..16 {
        let mut e = read_home(global, tenant).await?.ok_or_else(|| {
            SprigError::new(SprigCode::TenantNotReady, format!("no tenant {tenant}"))
        })?;
        if !f(&mut e)? {
            return Ok(e);
        }
        let value = e.encode()?;
        let r = global
            .txn(Txn {
                when: vec![Cmp::ModRev(key.clone(), e.rev)],
                then: vec![Op::Put {
                    key: key.clone(),
                    value: value.clone(),
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        if r.succeeded {
            // The typed fields again, from what was written.
            return HomeEntry::decode(&value, r.revision);
        }
    }
    Err(SprigError::new(
        SprigCode::CatalogConflict,
        format!("tenant {tenant}'s directory entry kept changing"),
    ))
}

#[cfg(test)]
mod tests;
