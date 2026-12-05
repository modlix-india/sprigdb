//! `__sprig_subtree`: tenant subtrees too large to inline.
//!
//! `SPRIG_TENANT_IN_SUBTREE(x)` and `SPRIG_TENANT_MANAGED(x)` become
//! `x IN (id, ...)` up to `rls.inline_subtree_max` tenants. Above
//! it, they read a table on each cluster the tenant uses, beside the name
//! layer's names table:
//!
//! ```text
//! __sprig_sys.__sprig_subtree (ancestor, descendant)
//!   one row per tenant d of tenant a's subtree (a itself included), for
//!   the tenants whose policies need it; written by the gateways (sprig_ctl)
//!   from the directory, when the subtree they read differs from what they
//!   last wrote
//! __sprig_sys.__sprig_subtree_v (descendant)
//!   the rows of the session's own tenant (from SESSION_USER(), the
//!   backend account t<a>_u<n>); SELECT granted to PUBLIC, so every
//!   account reads its own tenant's subtree and no other
//! ```
//!
//! The rewrite then binds `x IN (SELECT descendant FROM
//! __sprig_sys.__sprig_subtree_v)`; MariaDB's policy views and triggers
//! read the same view when the session's context says so (`"s"."subt"`,
//! `"s"."mant"`), else the context's own lists.

use super::text::quote;

/// The schema (the name layer's).
pub const SYS_SCHEMA: &str = "__sprig_sys";
/// The table.
pub const TABLE: &str = "__sprig_subtree";
/// The view every account reads.
pub const VIEW: &str = "__sprig_subtree_v";

/// The subquery a membership reads (`x IN (<this>)`).
#[must_use]
pub fn subquery() -> String {
    format!(
        "SELECT `descendant` FROM {}.{}",
        quote(SYS_SCHEMA),
        quote(VIEW)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memberships_read_the_view() {
        assert_eq!(
            subquery(),
            "SELECT `descendant` FROM `__sprig_sys`.`__sprig_subtree_v`"
        );
    }
}
