//! The backend target a tenant's logins carry (`principal.backend`): the
//! `engine-only` placeholder for every tenant, which names no MariaDB
//! account and never connects (SE445). `[gateway] backends_file` (MariaDB
//! accounts per tenant, or per user) is no longer read (SE1215).

use sprig_auth::account::TenantInfo;
use sprig_auth::{AuthUser, BackendResolver, BackendTarget};
use sprig_common::ids::{ClusterId, UserId};
use sprig_common::{Result, SprigError};
use sprig_provision::credentials::{SecretRef, SecretSource};

use super::locator::ENGINE_ONLY_CLUSTER;

/// The resolver every catalog login goes through (see the module docs).
#[derive(Debug, Clone, Copy, Default)]
pub struct EngineOnlyBackends;

impl EngineOnlyBackends {
    /// The target of every tenant: the placeholder cluster, no account.
    ///
    /// # Errors
    /// `Internal` if the placeholder's name were not a cluster id (a bug).
    pub fn target() -> Result<BackendTarget> {
        Ok(BackendTarget {
            cluster: ClusterId::new(ENGINE_ONLY_CLUSTER)
                .map_err(|e| SprigError::internal(e.to_string()))?,
            user: String::new(),
            credentials: SecretRef {
                source: SecretSource::Env("SPRIGDB_NO_BACKEND_ACCOUNT".to_owned()),
                section: None,
            },
        })
    }
}

impl BackendResolver for EngineOnlyBackends {
    fn backend(&self, _tenant: &TenantInfo, _user: &AuthUser) -> Result<BackendTarget> {
        Self::target()
    }

    fn backend_for(
        &self,
        _tenant: &TenantInfo,
        _user_id: UserId,
        _cluster: &ClusterId,
    ) -> Option<Result<BackendTarget>> {
        Some(Self::target())
    }
}
