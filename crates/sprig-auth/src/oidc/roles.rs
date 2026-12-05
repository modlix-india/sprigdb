//! Token roles: the roles an issuer's role mappings give a token login.
//!
//! ```text
//! a token's roles := every role mapping matching its claims, by the issuer
//!                    (claims' iss, active) in the session's snapshot
//!   each target names a role: `name` (host '%'), else `name@host`
//!   a name the tenant doesn't define: ignored (the login audits
//!   auth.token_roles_ignored); never created
//! the session: granted for its life, active from login with the default
//!   roles (A := defaults ∪ token roles); SET ROLE may name them, NONE
//!   drops them, DEFAULT and ALL include them
//! ```
//!
//! Sessions derive their token roles from the verified claims at every auth
//! version, so a changed mapping, a disabled issuer or a dropped role holds
//! from the next statement, as a `REVOKE` does.

use std::sync::Arc;

use serde_json::Value;
use sprig_catalog::TenantCatalog;
use sprig_common::ids::RoleId;

use super::mapping;
use super::{Issuer, VerifiedToken};
use crate::audit::{self, AuditEvent};
use crate::authz::state::AuthzState;
use crate::cache::TenantAuth;

/// The role a mapping's target text names: `name` with host `%`, else
/// `name@host` split at the last `@`.
#[must_use]
pub fn resolve(state: &AuthzState, name: &str) -> Option<RoleId> {
    state.role_named(name, "%").or_else(|| {
        let (n, h) = name.rsplit_once('@')?;
        state.role_named(n, h)
    })
}

/// `names` as role ids, and the names the tenant doesn't define.
#[must_use]
pub fn of_names(state: &AuthzState, names: &[String]) -> (Vec<RoleId>, Vec<String>) {
    let mut ids = Vec::new();
    let mut unknown = Vec::new();
    for n in names {
        match resolve(state, n) {
            Some(id) if !ids.contains(&id) => ids.push(id),
            Some(_) => {}
            None => unknown.push(n.clone()),
        }
    }
    (ids, unknown)
}

/// The issuer of `claims` among `issuers`: the active one whose `issuer`
/// is the claims' `iss`. SprigDB's own session tokens have none.
fn issuer_of<'a>(issuers: &'a [Arc<Issuer>], claims: &Value) -> Option<&'a Issuer> {
    let iss = claims.get("iss")?.as_str()?;
    if iss == crate::token::ISSUER {
        return None;
    }
    issuers
        .iter()
        .find(|i| i.spec.active && i.spec.issuer == iss)
        .map(AsRef::as_ref)
}

/// The token roles of a session whose verified claims are `claims`, at
/// `cat`: the role mappings of the claims' issuer, evaluated now, as role
/// ids the tenant defines. Empty without a matching active issuer.
#[must_use]
pub fn session_roles(cat: &TenantCatalog, claims: &Value) -> Vec<RoleId> {
    let (Some(auth), Some(state)) = (TenantAuth::of(cat), AuthzState::of(cat)) else {
        return Vec::new();
    };
    let Some(issuer) = issuer_of(auth.issuers(), claims) else {
        return Vec::new();
    };
    of_names(state, &mapping::map(&issuer.mappings, claims).roles).0
}

/// The audit of an accepted token login's roles: sets `success`'s detail
/// (the issuer and the roles taken), and answers the
/// `auth.token_roles_ignored` event naming the roles the tenant doesn't
/// define, if any, to emit after it. Those roles are never created.
#[must_use]
pub fn audit_login(
    success: &mut AuditEvent,
    token: &VerifiedToken,
    cat: &TenantCatalog,
) -> Option<AuditEvent> {
    // A catalog without the authorization module has no roles to take.
    let Some(state) = AuthzState::of(cat).filter(|s| s.is_migrated()) else {
        success.detail = Some(token.login_detail());
        return None;
    };
    let unknown = of_names(state, &token.roles).1;
    let defined: Vec<&str> = token
        .roles
        .iter()
        .filter(|n| !unknown.contains(n))
        .map(String::as_str)
        .collect();
    success.detail = Some(if defined.is_empty() {
        token.login_detail()
    } else {
        format!(
            "{}; token roles {}",
            token.login_detail(),
            defined.join(", ")
        )
    });
    if unknown.is_empty() {
        return None;
    }
    let mut e = success.clone();
    e.event = audit::events::TOKEN_ROLES_IGNORED;
    e.outcome = "ignored";
    e.reason = Some("undefined_role");
    e.detail = Some(format!(
        "issuer {}: roles the tenant doesn't define, ignored: {}",
        token.issuer,
        unknown.join(", ")
    ));
    Some(e)
}
