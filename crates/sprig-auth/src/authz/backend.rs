//! The account names a tenant's users have below the gateway.
//!
//! Every user of a tenant has the account name `t<tenant>_u<user>`
//! ([`account`]): the `DEFINER` the engine records for a user's stored code,
//! and the name row-level security keys a user's bound tables by. Nothing
//! creates a MariaDB account for it any more: the per-user MariaDB accounts,
//! their grants and their reconciler went with the MariaDB backend (SE445,
//! SE1740).

use sprig_common::ids::{TenantId, UserId};
use sprig_common::names::AccountName;

/// The account of `user` of `tenant` (user part; host `%`).
#[must_use]
pub fn account(tenant: TenantId, user: UserId) -> String {
    AccountName::User { tenant, user }.to_string()
}

/// The table of MongoDB retryable-write records in each database
/// (`__sprig_doc_sessions`). Clients never reach it: name checks refuse it
/// outside the gateway's internal statements.
pub const DOC_SESSIONS_TABLE: &str = "__sprig_doc_sessions";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_names_are_stable() {
        // Stored definers and row-level security's bound accounts hold this
        // spelling: it must never change.
        assert_eq!(account(TenantId(42), UserId(7)), "t42_u7");
        assert_eq!(account(TenantId(1), UserId(0)), "t1_u0");
    }
}
