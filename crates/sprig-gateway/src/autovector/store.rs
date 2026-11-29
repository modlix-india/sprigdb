//! The loop's records in the tenant catalog (`autovector` module):
//!
//! ```text
//! m/autovector/g/<name>                   GraphRecord (JSON)
//! m/autovector/events/<µs u64><seq u32>   Event (JSON), kept 30 days
//! m/autovector/cool/<target>              when the target was last decided (µs, 8 bytes)
//! ```
//!
//! Each write is a short engine transaction of its own and never bumps a
//! catalog version (as the automatic indexes' records). The graphs
//! themselves are the node's own vector indexes; these records say which
//! exist, why, and what happened, so a new leader of the tenant's unit
//! makes the same graphs again.

use serde::{Deserialize, Serialize};
use sprig_catalog::records::{Pk, RecordTx, RowTable, prefix_end, scan_all};
use sprig_common::{Result, SprigError};

use super::policy::{DAY_US, GraphRecord};

/// The module name.
pub(crate) const MODULE: &str = "autovector";
const GRAPHS: RowTable = RowTable::new(MODULE, "g");
const EVENTS: RowTable = RowTable::new(MODULE, "events");
const COOL: RowTable = RowTable::new(MODULE, "cool");
/// Days events are kept.
pub(crate) const EVENT_RETENTION_DAYS: u64 = 30;

/// One thing that happened.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Event {
    pub at_us: u64,
    /// The graph's name, or the target for a skipped candidate.
    pub graph: String,
    /// `recommended`, `building`, `validating`, `serving`, `ef_raised`,
    /// `rebuilding`, `dropped`, `rejected`, `failed`, `skipped`,
    /// `recall_low` (a declared index: alert only).
    pub what: String,
    pub detail: String,
}

fn bad(what: &str, e: impl std::fmt::Display) -> SprigError {
    SprigError::internal(format!("autovector record {what} doesn't decode: {e}"))
}

fn json<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(v).map_err(|e| SprigError::internal(e.to_string()))
}

/// Every graph record.
///
/// # Errors
/// The record store's; `Internal` for a record that doesn't decode.
pub(crate) async fn graphs(rec: &mut dyn RecordTx) -> Result<Vec<GraphRecord>> {
    let lo = GRAPHS.prefix();
    let mut out = Vec::new();
    for (_, v) in scan_all(rec, &lo, &prefix_end(&lo)).await? {
        out.push(serde_json::from_slice(&v).map_err(|e| bad("g", e))?);
    }
    Ok(out)
}

/// Writes a graph record.
///
/// # Errors
/// The record store's.
pub(crate) async fn put_graph(rec: &mut dyn RecordTx, r: &GraphRecord) -> Result<()> {
    let key = GRAPHS.key(&Pk::new().bytes(r.name.as_bytes()));
    rec.put(&key, &json(r)?).await
}

/// When `target` was last decided.
///
/// # Errors
/// The record store's.
pub(crate) async fn cooled(rec: &mut dyn RecordTx, target: &str) -> Result<Option<u64>> {
    let key = COOL.key(&Pk::new().bytes(target.as_bytes()));
    Ok(rec
        .get(&key)
        .await?
        .and_then(|v| <[u8; 8]>::try_from(v.as_slice()).ok())
        .map(u64::from_be_bytes))
}

/// Marks `target` decided at `at_us`.
///
/// # Errors
/// The record store's.
pub(crate) async fn cool(rec: &mut dyn RecordTx, target: &str, at_us: u64) -> Result<()> {
    let key = COOL.key(&Pk::new().bytes(target.as_bytes()));
    rec.put(&key, &at_us.to_be_bytes()).await
}

/// Records an event (`seq` keeps events of one microsecond apart).
///
/// # Errors
/// The record store's.
pub(crate) async fn event(rec: &mut dyn RecordTx, e: &Event, seq: u32) -> Result<()> {
    let key = EVENTS.key(&Pk::new().u64(e.at_us).u32(seq));
    rec.put(&key, &json(e)?).await
}

/// Deletes events older than [`EVENT_RETENTION_DAYS`].
///
/// # Errors
/// The record store's.
pub(crate) async fn purge(rec: &mut dyn RecordTx, now_us: u64) -> Result<usize> {
    let lo = EVENTS.prefix();
    let hi = EVENTS.key(&Pk::new().u64(now_us.saturating_sub(EVENT_RETENTION_DAYS * DAY_US)));
    let old = rec.scan(&lo, &hi, 1000).await?;
    for (k, _) in &old {
        rec.delete(k).await?;
    }
    Ok(old.len())
}
