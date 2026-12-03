//! The Admin API's DC calls beside `DataCenters.RegisterDc|ListDcs|GetDc`:
//!
//! ```text
//! POST /admin/v1/dcs/{dc}:drain | :undrain   stop or resume placing new tenants in a DC
//! GET  /admin/v1/dcs:latency                 the measured latency matrix
//! ```
//!
//! (They lived beside the tenant DC failover calls, which went in P3 slice
//! 13.)

use super::{AdminService, invalid};
use sprig_common::Result;

impl AdminService {
    /// `DataCenters.DrainDc` and `UndrainDc`.
    ///
    /// # Errors
    /// 39503 for an unknown DC; a DC in another state; the store's errors.
    pub async fn set_dc_draining(
        &self,
        dc: &str,
        drain: bool,
    ) -> Result<sprig_meta::bootstrap::DcRecord> {
        let dc = sprig_common::ids::DcId::new(dc).map_err(|e| invalid(e.to_string()))?;
        crate::latency::set_draining(&*self.stores.global, &dc, drain).await
    }

    /// The measured latency matrix.
    ///
    /// # Errors
    /// The store's errors.
    pub async fn latency_matrix(&self) -> Result<serde_json::Value> {
        let m = crate::latency::Matrix::read(&*self.stores.global).await?;
        let rows: Vec<serde_json::Value> = m
            .rows()
            .iter()
            .map(|((a, b), r)| {
                serde_json::json!({"from": a.as_str(), "to": b.as_str(), "p50_ms": r.p50_ms,
                    "p90_ms": r.p90_ms, "p99_ms": r.p99_ms, "reachable": r.reachable,
                    "samples": r.samples, "at": r.at})
            })
            .collect();
        Ok(serde_json::json!({"rows": rows}))
    }
}
