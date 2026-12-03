//! The Admin API's residency calls, and the intake of gateways' traffic
//! reports:
//!
//! ```text
//! POST /admin/v1/tenants/{name}:residency {"policy": "...", "deny_remote_access": true,
//!                                        "apply": false}: the residency plan, or apply
//! GET  /admin/v1/tenants/{name}/residency the policy, allowed DCs and state
//! POST /admin/v1/traffic/reports         gateways' counts (no bearer token:
//!                                        counts only, on the private Admin port)
//! ```
//!
//! Moving a tenant to another data center (`:move`, `/move`), its traffic
//! window (`/traffic`) and the DC pin (`:pin`, `:unpin`) went with the DC
//! moves in P3 slice 13 (K3). Gateways still send traffic reports; they
//! are counted and dropped.

use std::sync::Arc;

use sprig_common::Result;

use super::{AdminService, invalid};

impl AdminService {
    /// The same service with the residency calls.
    #[must_use]
    pub fn with_residency(mut self, r: Arc<crate::residency::Residency>) -> Self {
        self.residency = Some(r);
        self
    }

    fn residency(&self) -> Result<&Arc<crate::residency::Residency>> {
        self.residency
            .as_ref()
            .ok_or_else(|| invalid("this controller doesn't serve residency"))
    }

    /// `Tenants.SetResidency` (`:residency`): the plan, and with `apply`
    /// the policy.
    ///
    /// # Errors
    /// As [`crate::residency::Residency::set`].
    pub async fn set_residency(
        &self,
        name: &str,
        req: crate::residency::ResidencyRequest,
    ) -> Result<crate::residency::ResidencyView> {
        self.residency()?.set(name, &req).await
    }

    /// `Tenants.GetResidency`.
    ///
    /// # Errors
    /// As [`crate::residency::Residency::show`].
    pub async fn get_residency(&self, name: &str) -> Result<crate::residency::ResidencyView> {
        self.residency()?.show(name).await
    }

    /// A gateway's traffic report: counted, and dropped (nothing reads the
    /// traffic windows since the DC moves went).
    #[must_use]
    pub fn traffic_report(&self, batch: &serde_json::Value) -> serde_json::Value {
        let rows = batch
            .get("rows")
            .and_then(serde_json::Value::as_array)
            .map_or(0, Vec::len);
        metrics::counter!("sprig_controller_traffic_reports_total").increment(1);
        serde_json::json!({ "rows": rows })
    }
}
