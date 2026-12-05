//! Validation `CHECK` failures as 39863.

#![allow(clippy::unwrap_used)]

use super::*;

#[test]
fn check_failures_become_39863() {
    remember_check("sprig_lc7_v2", "discount_rules", "discount above 20%");
    let e = SprigError::backend(
        4025,
        *b"23000",
        "CONSTRAINT `sprig_lc7_v2` failed for `shop`.`orders`",
    );
    let m = map_check_error(e);
    assert_eq!(m.code(), Some(SprigCode::LogicValidationFailed));
    assert_eq!(m.message, "discount above 20%");
    let e = SprigError::backend(
        3819,
        *b"HY000",
        "Check constraint 'sprig_lc7_v2' is violated.",
    );
    assert_eq!(map_check_error(e).message, "discount above 20%");
    // The engine's own answer for a validation's CHECK form.
    let e = SprigError::standard(
        4025,
        *b"23000",
        "CONSTRAINT `sprig_lc7_v2` failed for `shop`.`orders`",
    );
    assert_eq!(map_check_error(e).message, "discount above 20%");
    let other = map_check_error(SprigError::backend(
        4025,
        *b"23000",
        "CONSTRAINT `c1` failed",
    ));
    assert!(other.code().is_none());
    assert_eq!(binding_of(&subscription_name(42)), Some(42));
}
