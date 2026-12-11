//! Closed timestamps per unit (N2 M12; SE2006): a unit's leader writes,
//! through the unit's own log, a timestamp below which no commit of the
//! unit will come after that entry.
//!
//! ```text
//! the entry:  one put of the unit's bookkeeping field `closed_ts` = ts
//!             (8 bytes, big-endian); the store doesn't keep it, the apply
//!             step raises the unit's highest timestamp (and the node's,
//!             kept in the unit's bookkeeping `max_ts`) to ts
//! the leader: ts = its visible timestamp, read before the proposal: every
//!             commit at or below it is in the overlay, so its entry is in
//!             the unit's log already (SE1948), ahead of this one; every
//!             later commit here takes a higher timestamp from the clock
//! a later leader: takes the unit only once it applied every committed
//!             entry, and moves its clock above the highest timestamp
//!             applied (Engine::lead_at), so above ts; a restarted node
//!             or one built from a snapshot reads `max_ts` back
//! so: on any replica that applied the entry, no commit of the unit at
//!     or below ts comes after it, whoever leads the unit later. A commit
//!     across units' part (a participant's finishing entry) is the
//!     exception the readers already hold for: a leader doesn't close a
//!     unit that holds a prepare record
//! when: on demand. A reader that waits on a unit (the merged feed)
//!     asks for it to be closed at or above a timestamp
//!     ([`Engine::want_closed`]); the leader closes it then, at most once
//!     per [`CLOSE_GAP_MS`] of its clock, one entry at a time. A replica
//!     that doesn't lead the unit hands the ask to the unit's leader
//!     through the replicated log ([`crate::ReplicatedLog::want_closed`]:
//!     Raft's own frames, coalesced per node pair)
//! ```
//!
//! An idle unit writes nothing while nobody waits on it.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use crate::Engine;
use crate::keys::{self, Ts};
use crate::log::{Durability, UnitId};
use crate::store::Cf;

/// The bookkeeping field a closed-timestamp entry writes.
pub(crate) const FIELD: &[u8] = b"closed_ts";

/// The least a unit's closed timestamp moves by from one entry to the
/// next, in milliseconds of the leader's clock: under steady demand an
/// idle unit takes at most one entry per this many milliseconds.
pub const CLOSE_GAP_MS: u64 = 10;

/// A unit's closing on its leader.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Closing {
    /// The leader epoch the rest is of.
    epoch: u64,
    /// The last entry proposed: its index and timestamp.
    index: u64,
    ts: u64,
}

/// What each unit led here last closed at.
#[derive(Debug, Default)]
pub(crate) struct Closings(Mutex<HashMap<UnitId, Closing>>);

/// The payload of `unit`'s closed-timestamp entry at `ts`.
#[must_use]
pub(crate) fn payload(unit: UnitId, ts: u64) -> Vec<u8> {
    let mut p = crate::log::payload::Payload::with_capacity(48);
    p.put(
        Cf::Data,
        &keys::unit_meta_key(unit.0, FIELD),
        &ts.to_be_bytes(),
    );
    p.into_bytes()
}

/// The timestamp a log entry of `unit` closes, when it is a
/// closed-timestamp entry ([`payload`]).
#[must_use]
pub fn closed_of(unit: UnitId, data: &[u8]) -> Option<u64> {
    // One put under the unit's bookkeeping: a look at the first key's
    // leading bytes (the reserved tenant) rules out every data write.
    if data.len() < 12 || data[1] != 1 || data[4..12] != [0xFF; 8] {
        return None;
    }
    let (cf, k, v) = crate::log::payload::single_put(data)?;
    if cf != Cf::Data || k != keys::unit_meta_key(unit.0, FIELD).as_slice() {
        return None;
    }
    Some(u64::from_be_bytes(v.try_into().ok()?))
}

impl Engine {
    /// Asks that `unit`'s closed timestamp reach `want` (a reader waits on
    /// the unit: SE2006). On the unit's leader it proposes a
    /// closed-timestamp entry, unless one is on its way or the last one
    /// is less than [`CLOSE_GAP_MS`] old; on another replica the ask goes
    /// to the leader. Returns at once; an ask that isn't met is asked
    /// again by its reader. Nothing on a unit that isn't replicated (its
    /// readers take the node's visible timestamp).
    pub fn want_closed(&self, unit: UnitId, want: u64) {
        if !self.is_replicated_unit(unit) {
            return;
        }
        let epoch = self.leader_epoch(unit);
        if epoch == 0 {
            if let Some(r) = self.replicated_log() {
                r.want_closed(unit, want);
            }
            return;
        }
        self.close_led(unit, epoch, want);
    }

    /// [`Engine::want_closed`] asked of this node by another replica of
    /// `unit` (through the replicated log): acted on only while this node
    /// leads the unit, never sent on.
    pub fn close_here(&self, unit: UnitId, want: u64) {
        let epoch = self.leader_epoch(unit);
        if epoch > 0 && self.is_replicated_unit(unit) {
            self.close_led(unit, epoch, want);
        }
    }

    /// [`Engine::want_closed`] on the unit's leader.
    fn close_led(&self, unit: UnitId, epoch: u64, want: u64) {
        let applied = self.last_applied_of(unit);
        let closings = &self.leaders().closings;
        let last = {
            let m = closings.0.lock().unwrap_or_else(PoisonError::into_inner);
            m.get(&unit).copied().filter(|c| c.epoch == epoch)
        };
        if let Some(c) = last
            && (c.ts >= want || c.index > applied)
        {
            // Closed there already, or the last entry isn't applied yet.
            return;
        }
        // A participant's part of a commit across units lands later, at
        // its transaction's timestamp: no closing over it.
        match crate::txn::has_prepare_records(self.store().as_ref(), unit.0) {
            Ok(false) => {}
            _ => return,
        }
        // The ask carries a timestamp from another clock (HLC: the clock
        // moves up to it), so the entry can close at or above it.
        let shared = self.txn_shared();
        shared.observe(Ts(want));
        let ts = shared.visible_ts().0;
        let floor = last.map_or(0, |c| c.ts).max(self.unit_readable_ts(unit));
        let gap = Ts::from_parts(CLOSE_GAP_MS, 0).0;
        if ts <= floor || last.is_some_and(|c| ts < c.ts.saturating_add(gap)) {
            return;
        }
        match self.propose_under(unit, epoch, payload(unit, ts), Durability::Strict) {
            Ok(t) => {
                closings
                    .0
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(
                        unit,
                        Closing {
                            epoch,
                            index: t.index(),
                            ts,
                        },
                    );
            }
            Err(e) => {
                tracing::debug!(unit = unit.0, error = %e, "closing a unit's timestamp was refused");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_closed_entry_reads_back_for_its_unit_only() {
        let p = payload(UnitId(42), 77);
        assert_eq!(closed_of(UnitId(42), &p), Some(77));
        assert_eq!(closed_of(UnitId(43), &p), None);
        let mut other = crate::log::payload::Payload::new();
        other.put(
            Cf::Data,
            &keys::unit_meta_key(42, b"max_ts"),
            &77u64.to_be_bytes(),
        );
        assert_eq!(closed_of(UnitId(42), &other.into_bytes()), None);
        assert_eq!(closed_of(UnitId(42), &[1, 1]), None);
    }
}
