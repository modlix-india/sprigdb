//! The catalog side of tenant bootstrap: the progress record
//! `sprig.bootstrap` in the tenant's catalog records.
//!
//! The directory, placement and job sides live in `sprig-controller`
//! (`tenants`); the catalog's format is written by
//! `Migrator::bootstrap_records`. Every step is idempotent: the progress
//! record is rewritten as each step finishes, so a re-run after a crash
//! continues where it stopped. Progress writes are unversioned
//! ("intermediate states commit without a version"), so caches don't
//! reload for them. There is no catalog schema to create or drop (SE1720).

use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use sprig_common::ids::ClusterId;
use sprig_common::{Result, SprigError};

use crate::sql::rfc3339;

/// The internal key holding bootstrap progress.
pub const BOOTSTRAP_KEY: &str = "sprig.bootstrap";

/// How far a bootstrap got.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BootstrapStep {
    /// The schema exists and every migration ran.
    Migrated,
    /// The ancestry and ancestors' settings are copied.
    Ancestry,
    /// Other crates' hooks ran (admin user, backend accounts).
    Hooks,
    /// Done; the directory entry becomes `active`.
    Done,
}

/// The value of `sprig.bootstrap`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapProgress {
    /// The last finished step.
    pub step: BootstrapStep,
    /// The cluster placement chose.
    pub cluster: ClusterId,
    /// Why: `requested` (`--cluster`) or `fewest_tenants` (the cluster
    /// with the fewest tenants).
    pub placement: String,
    /// The clusters considered, with their tenant counts.
    #[serde(default)]
    pub considered: Vec<(ClusterId, u64)>,
    /// When the step finished, RFC 3339 UTC (for people).
    pub at: String,
}

/// Writes `sprig.bootstrap` in the tenant's records.
///
/// # Errors
/// The records' errors.
#[allow(clippy::too_many_arguments)] // the record's fields
pub async fn write_progress_records(
    records: &dyn crate::records::RecordStore,
    tenant: sprig_common::ids::TenantId,
    step: BootstrapStep,
    cluster: &ClusterId,
    placement: &str,
    considered: &[(ClusterId, u64)],
    at: SystemTime,
) -> Result<()> {
    let p = BootstrapProgress {
        step,
        cluster: cluster.clone(),
        placement: placement.to_owned(),
        considered: considered.to_vec(),
        at: rfc3339(at),
    };
    let value = serde_json::to_value(&p)
        .map_err(|e| SprigError::internal(format!("encoding {BOOTSTRAP_KEY}: {e}")))?;
    let mut tx = records.begin(tenant).await?;
    crate::store::rec::CoreRecords::put_internal(&mut *tx, BOOTSTRAP_KEY, &value, 0, at).await?;
    tx.commit().await
}

/// `sprig.bootstrap` from the tenant's records ([`write_progress_records`]).
///
/// # Errors
/// The records' errors; `Internal` for a bad record.
pub async fn read_progress_records(
    records: &dyn crate::records::RecordStore,
    tenant: sprig_common::ids::TenantId,
) -> Result<Option<BootstrapProgress>> {
    let mut tx = records.begin(tenant).await?;
    let v = crate::store::rec::CoreRecords::internal(&mut *tx, BOOTSTRAP_KEY).await;
    let _ = tx.rollback().await;
    v?.map(serde_json::from_value)
        .transpose()
        .map_err(|e| SprigError::internal(format!("bad {BOOTSTRAP_KEY}: {e}")))
}
