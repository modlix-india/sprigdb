use std::sync::Arc;
use std::time::Duration;

use super::WriteFence;
use crate::time::{Clock, ManualClock};

fn fence() -> (Arc<ManualClock>, WriteFence) {
    let c = Arc::new(ManualClock::new());
    let f = WriteFence::new("dc-a", Arc::clone(&c) as Arc<dyn Clock>);
    (c, f)
}

fn grant(c: &ManualClock, f: &WriteFence, valid: Duration) {
    let sent = c.now();
    f.publish(Some((sent, sent + valid, c.wall() + valid)));
}

#[test]
fn off_allows_everything_and_on_needs_a_permit() {
    let (c, f) = fence();
    assert!(f.allows(7), "not enforced: everything goes");
    f.set_enforcing(true);
    assert!(!f.allows(7), "enforced without a permit");
    grant(&c, &f, Duration::from_secs(5));
    assert!(f.allows(7));
    assert_eq!(f.remaining(), Duration::from_secs(5));
    c.advance(Duration::from_secs(5));
    assert!(!f.allows(7), "the permit ran out");
    f.publish(None);
    assert!(!f.permit_holds());
}

#[test]
fn exempt_units_are_never_fenced() {
    let (_c, f) = fence();
    f.set_enforcing(true);
    f.set_exempt(Box::new(|u| u == 9));
    assert!(f.allows(9));
    assert!(!f.allows(8));
}

#[test]
fn a_stopped_clock_ends_the_permit_and_only_a_later_renewal_restores_it() {
    let (c, f) = fence();
    f.set_enforcing(true);
    let before = c.now();
    c.advance(Duration::from_millis(10));
    grant(&c, &f, Duration::from_secs(5));
    assert!(f.allows(1));
    c.advance(Duration::from_millis(10));
    f.clock_stopped();
    assert!(!f.allows(1), "dropped at once");
    // An answer to a renewal sent before the stop installs nothing.
    f.publish(Some((
        before,
        before + Duration::from_secs(10),
        c.wall() + Duration::from_secs(10),
    )));
    assert!(!f.allows(1));
    c.advance(Duration::from_millis(1));
    grant(&c, &f, Duration::from_secs(5));
    assert!(f.allows(1), "renewed after the stop");
    assert_eq!(f.counts().stops, 1);
}

#[test]
fn the_wall_clock_ends_a_permit_too() {
    // N3P-8: a resumed VM's monotonic clock lost the frozen time; its wall
    // clock was set forward. A ManualClock moves both together, so model the
    // wall step with a grant whose wall end is already past.
    let (c, f) = fence();
    f.set_enforcing(true);
    let sent = c.now();
    f.publish(Some((
        sent,
        sent + Duration::from_secs(5),
        c.wall() - Duration::from_millis(1),
    )));
    assert!(!f.allows(1), "past its end on the wall clock");
}
