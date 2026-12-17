//! Unit leadership on this node, and state rebuilt when it changes.
//!
//! Whatever a unit keeps in memory beside its keys (id blocks, the
//! newest queue lane states, stream producer state) is a cache of what
//! its log wrote. When a node becomes a unit's leader it must rebuild
//! those caches from the store, not trust anything it held before: a
//! leader elsewhere may have written in between. Each unit led here has a
//! **leader epoch**: a number that changes every time this node takes the
//! unit's leadership (0 while it doesn't lead it). A cache records the
//! epoch it was built under and rebuilds itself when the epoch differs.
//!
//! On one node every unit is led here from the start, under the epoch the
//! engine opened with. On a replicated engine only the node's own unit is;
//! a tenant unit is led here from when the node's Raft group for it calls
//! [`Engine::lead_at`] (with the Raft term as the epoch) until it calls
//! [`Engine::step_down`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use bytes::Bytes;
use sprig_common::{Result, SprigError};

use crate::Engine;
use crate::log::UnitId;
use crate::txn::{LockRequest, Locked, TxnOptions};

/// Told when this node takes or loses a unit's leadership.
pub trait LeaderListener: Send + Sync {
    /// `unit` is led here under `epoch` (0: no longer led here).
    fn leader_changed(&self, unit: UnitId, epoch: u64);
}

/// The leadership table of a node.
pub(crate) struct Leaders {
    /// The epoch every unit not listed has: units are led here by default.
    pub(crate) base: u64,
    /// Replicated: tenant units not listed aren't led here (epoch 0).
    replicated: bool,
    /// Units whose leadership changed since the engine opened.
    changed: RwLock<HashMap<UnitId, u64>>,
    next: AtomicU64,
    listeners: RwLock<Vec<Arc<dyn LeaderListener>>>,
    /// Closed timestamps proposed for units led here (SE2006).
    pub(crate) closings: crate::closed::Closings,
    /// Tests: told of each step of [`Engine::lead_at`]'s closed window.
    take_probe: RwLock<Option<TakeProbe>>,
}

/// A test's probe of [`Engine::lead_at`]'s closed window (SE2356).
pub type TakeProbe = Arc<dyn Fn(UnitId, TakePhase) + Send + Sync>;

/// A step of [`Engine::lead_at`]'s closed window (SE2356), for
/// [`Engine::set_take_probe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakePhase {
    /// Before the unit's lock holders are doomed and its range closed.
    Closing,
    /// The range is closed: no record lock is granted in it, and the
    /// unit's prepared transactions' locks aren't restored yet.
    Closed,
    /// The restore is done and the range open again.
    Reopened,
}

impl Leaders {
    pub(crate) fn new(base: u64, replicated: bool) -> Self {
        Self {
            base,
            replicated,
            changed: RwLock::default(),
            next: AtomicU64::new(base + 1),
            listeners: RwLock::default(),
            closings: crate::closed::Closings::default(),
            take_probe: RwLock::default(),
        }
    }

    fn probe(&self, unit: UnitId, phase: TakePhase) {
        let p = self
            .take_probe
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(p) = p {
            p(unit, phase);
        }
    }

    pub(crate) fn epoch(&self, unit: UnitId) -> u64 {
        self.changed
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&unit)
            .copied()
            .unwrap_or_else(|| {
                if self.replicated && unit != crate::NODE_UNIT && unit.0 != u64::MAX {
                    0
                } else {
                    self.base
                }
            })
    }

    fn set(&self, unit: UnitId, epoch: u64) {
        self.changed
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(unit, epoch);
        let ls = self
            .listeners
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for l in ls {
            l.leader_changed(unit, epoch);
        }
    }
}

impl Engine {
    /// The epoch under which this node leads `unit`; 0 if it doesn't.
    #[must_use]
    pub fn leader_epoch(&self, unit: UnitId) -> u64 {
        self.leaders().epoch(unit)
    }

    /// This node takes `unit`'s leadership: a fresh epoch, so every cache
    /// of the unit rebuilds from the store. Returns the epoch (callers
    /// that only take the leadership may ignore it).
    #[allow(clippy::must_use_candidate)]
    pub fn lead(&self, unit: UnitId) -> u64 {
        let l = self.leaders();
        let e = l.next.fetch_add(1, Ordering::AcqRel);
        self.lead_at(unit, e);
        e
    }

    /// This node takes `unit`'s leadership under `epoch`, which must differ
    /// from every epoch this node led the unit under before (a replicated
    /// node passes the Raft term it leads in). The node's clock moves above
    /// every version the store applied, so the new leader's commits come
    /// after its predecessors'.
    pub fn lead_at(&self, unit: UnitId, epoch: u64) {
        self.txn_shared().observe(self.applied_max_ts());
        // Led here already under another epoch (no step-down between): the
        // old epoch ends before anything drops, as at a step-down, so read
        // views that read the unit under it end (SE1611).
        let prior = self.leaders().epoch(unit);
        if self.is_replicated_unit(unit) && prior > 0 && prior != epoch {
            self.leaders().set(unit, 0);
            self.txn_shared().count_leader_change();
        }
        // Nothing from before counts: transactions that locked the unit's
        // rows while another node led it roll back, and versions an older
        // leadership of this node left pending are gone (each is applied
        // already, or was replaced in the log). From that doom until the
        // prepared transactions below hold their rows again, no record
        // lock is granted in the unit (SE2356): a writer that came in
        // between would hold a row beside a prepared branch, commit once
        // the unit counts as led, and the branch's commit would write its
        // older value over it. Row locks don't check leadership, so the
        // lock table refuses them (1213, retryable) while the range is
        // closed.
        let closed = self.forget_unit_state(unit, "took", true);
        // A split's fence was this node's, for a cutover it proposed as an
        // earlier leader: that entry is applied by now or was replaced.
        self.shards().lift(unit);
        let replicated = self.is_replicated_unit(unit);
        if replicated {
            // Commits across units prepared here under earlier leaders, or
            // anchored here: read back (their keys locked again) before the
            // unit counts as led, so nothing reads or writes past them.
            self.txn_shared().cross_taking(unit.0, true);
            self.txn_shared().load_cross_led(self, unit.0);
            // Prepared XA branches recorded in the unit, and the shares of
            // branches recorded in other units: listed and their rows
            // locked again before the unit counts as led, so no writer
            // changes a row a prepared branch holds (SE2290; before, they
            // were read back after, and a writer could take a row first).
            self.txn_shared().load_xa_of(self, Some(unit.0), true);
            self.txn_shared()
                .load_xa_shares_of(self, Some(unit.0), true);
        }
        // Every lock a prepared transaction holds in the unit is back:
        // writers from now on wait behind them.
        if closed.is_some() {
            drop(closed);
            self.leaders().probe(unit, TakePhase::Reopened);
        }
        let l = self.leaders();
        l.next.fetch_max(epoch.saturating_add(1), Ordering::AcqRel);
        l.set(unit, epoch);
        self.txn_shared().count_leader_change();
        if replicated {
            self.txn_shared().cross_taking(unit.0, false);
            // The resolver finishes them from the anchors' records (not
            // from here: this may run inside the log's own turn).
        }
    }

    /// This node no longer leads `unit`. Transactions holding or waiting
    /// for the unit's locks are rolled back at their next step with 1213
    /// (their locks mean nothing once another node leads the unit), and
    /// caches of the unit's state drop (epoch 0). Commits already proposed
    /// fail as retryable if the new leader's log replaces them; replies
    /// that read their early-released writes fail with them.
    pub fn step_down(&self, unit: UnitId) {
        self.leaders().set(unit, 0);
        // Counted after the epoch is 0 and before the pending versions
        // drop: a read view that read the unit under the old epoch sees the
        // count move after any read that could miss them, and ends
        // (`Txn::check_led`, SE1611).
        self.txn_shared().count_leader_change();
        let _ = self.forget_unit_state(unit, "lost", false);
        self.shards().lift(unit);
        // Commits across units this node was finishing for the unit are
        // its next leader's: the resolver drops what is kept of them here.
    }

    /// Dooms the unit's lock holders and drops its pending versions. With
    /// `close`, no record lock is granted in the unit's range from the
    /// doom until the returned guard drops (SE2356).
    fn forget_unit_state(&self, unit: UnitId, what: &str, close: bool) -> Option<Reopen<'_>> {
        if unit == crate::NODE_UNIT || unit.0 == crate::keys::META_TENANT || !self.is_replicated() {
            return None;
        }
        let range = crate::shards::unit_data_range(unit);
        let shared = self.txn_shared();
        // Prepared XA transactions of the unit are listed again from its
        // store by whichever node leads it.
        let (others, owners) = shared.forget_xa_of(unit.0);
        // Their shares in units still led here keep their rows locked
        // (SE2290); the shares in this unit are its next leader's. The
        // shares' own owners hold those rows before the branches' owners
        // let go, so no waiting writer is granted one in between (SE2331).
        shared.forget_xa_shares_of(unit.0);
        for u in others {
            if u != unit.0 && self.leader_epoch(UnitId(u)) > 0 {
                shared.load_xa_shares_of(self, Some(u), false);
            }
        }
        shared.release_xa_owners(&owners);
        let doomed = if close {
            self.leaders().probe(unit, TakePhase::Closing);
            let d = shared.locks.doom_and_close(&range);
            self.leaders().probe(unit, TakePhase::Closed);
            d
        } else {
            shared.locks.doom_range(&range)
        };
        let dropped = shared.overlay.remove_range(&range);
        if !doomed.is_empty() || dropped > 0 {
            tracing::info!(
                unit = unit.0,
                transactions = doomed.len(),
                pending_versions = dropped,
                "this node {what} the unit's leadership: its lock holders roll back"
            );
        }
        close.then(|| Reopen {
            locks: &shared.locks,
            range,
        })
    }

    /// Tests only: `probe` is called at each step of [`Engine::lead_at`]'s
    /// closed window ([`TakePhase`]), on the thread that takes the unit;
    /// `None` removes it. Costs one read lock per unit taken.
    #[doc(hidden)]
    pub fn set_take_probe(&self, probe: Option<TakeProbe>) {
        *self
            .leaders()
            .take_probe
            .write()
            .unwrap_or_else(PoisonError::into_inner) = probe;
    }

    /// Registers a listener for leadership changes.
    pub fn on_leader_change(&self, l: Arc<dyn LeaderListener>) {
        self.leaders()
            .listeners
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(l);
    }
}

/// A unit's range closed to new record locks while this node takes the
/// unit's leadership ([`crate::locks::LockTable::doom_and_close`],
/// SE2356); reopened when dropped, at the end of [`Engine::lead_at`]'s
/// restore of the unit's prepared transactions, or on a panic in it.
struct Reopen<'a> {
    locks: &'a crate::locks::LockTable,
    range: crate::keys::KeyRange,
}

impl Drop for Reopen<'_> {
    fn drop(&mut self) {
        self.locks.reopen(&self.range);
    }
}

/// Ids from a counter record, handed out in blocks: each block is one
/// commit that raises the counter (through the unit's log), and the ids
/// of a block are handed out from memory. A block taken under an older
/// leader epoch is dropped, never reused: a new leader starts from the
/// counter, so ids stay unique across leaders and restarts (with gaps).
pub struct IdBlocks {
    engine: Engine,
    key: Bytes,
    unit: UnitId,
    block: u64,
    state: Mutex<IdState>,
}

#[derive(Debug, Default)]
struct IdState {
    epoch: u64,
    next: u64,
    limit: u64,
}

impl std::fmt::Debug for IdBlocks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IdBlocks")
            .field("unit", &self.unit)
            .field("block", &self.block)
            .finish_non_exhaustive()
    }
}

impl IdBlocks {
    /// Ids from the counter at `key` (a key of the unit that holds it),
    /// `block` at a time. The counter holds the next id not yet taken
    /// (8 bytes, big-endian); a missing counter starts at 1.
    #[must_use]
    pub fn new(engine: Engine, key: impl Into<Bytes>, block: u64) -> Self {
        let key = key.into();
        let unit = engine.unit_of_key(&key);
        Self {
            engine,
            key,
            unit,
            block: block.max(1),
            state: Mutex::new(IdState::default()),
        }
    }

    /// The next id.
    ///
    /// # Errors
    /// This node doesn't lead the unit, or the commit raising the counter
    /// failed.
    pub fn next(&self) -> Result<u64> {
        let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let epoch = self.engine.leader_epoch(self.unit);
        if epoch == 0 {
            return Err(SprigError::internal(format!(
                "ids: unit {} isn't led here",
                self.unit.0
            )));
        }
        if s.epoch != epoch || s.next >= s.limit {
            let from = self.take_block()?;
            *s = IdState {
                epoch,
                next: from,
                limit: from + self.block,
            };
        }
        let id = s.next;
        s.next += 1;
        Ok(id)
    }

    /// Raises the counter by a block in one commit; returns the block's
    /// first id once the commit is durable.
    fn take_block(&self) -> Result<u64> {
        let mut t = self.engine.begin(TxnOptions::default())?;
        let from = match t.lock_get_blocking(&self.key, LockRequest::for_update())? {
            Locked::Row(Some(v)) => u64::from_be_bytes(
                v.as_ref()
                    .try_into()
                    .map_err(|_| SprigError::internal("ids: the counter is corrupt"))?,
            ),
            Locked::Row(None) | Locked::Skipped => 1,
        };
        let to = from
            .checked_add(self.block)
            .ok_or_else(|| SprigError::internal("ids: the counter is exhausted"))?;
        t.put(self.key.to_vec(), Bytes::copy_from_slice(&to.to_be_bytes()))?;
        t.commit()?.wait()?;
        Ok(from)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::config::{EngineConfig, StoreKind};
    use crate::keys::{KeyPrefix, kind};
    use crate::testutil::TempDir;

    fn counter(tenant: u64) -> Vec<u8> {
        KeyPrefix {
            tenant,
            shard: 0,
            object: 9,
            kind: kind::COUNTERS,
            index: 0,
        }
        .to_vec()
    }

    fn open(dir: &TempDir) -> Engine {
        let mut c = EngineConfig::new(dir.path());
        c.store = StoreKind::Rocks;
        c.checkpoint_interval = std::time::Duration::ZERO;
        c.log.sync = crate::log::SyncMode::Off;
        Engine::open(c).unwrap()
    }

    struct Count(AtomicUsize);

    impl LeaderListener for Count {
        fn leader_changed(&self, _: UnitId, _: u64) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// SE2356's lock table side: closing a range dooms its holders and
    /// refuses every record lock in it (plain, run, insert probe) until it
    /// is reopened as often as it was closed; keys outside it and the
    /// restore of a prepared transaction's lock are not refused.
    #[test]
    #[allow(clippy::many_single_char_names)]
    fn a_closed_range_grants_no_record_lock_until_it_reopens() {
        use crate::keys::KeyRange;
        use crate::locks::{Acquire, LockMode, LockTable};
        let t = Arc::new(LockTable::default());
        let w = Arc::new(AtomicUsize::new(0));
        let range = KeyRange {
            start: b"b".to_vec(),
            end: Some(b"d".to_vec()),
        };
        let (a, c, z) = (
            Bytes::from_static(b"a"),
            Bytes::from_static(b"c"),
            Bytes::from_static(b"z"),
        );
        let granted = |g: &Acquire| matches!(g, Acquire::Granted { .. });
        assert!(granted(&t.acquire(
            1,
            &w,
            &c,
            LockMode::Exclusive,
            true,
            true
        )));
        assert_eq!(t.doom_and_close(&range), vec![1]);
        assert!(t.is_doomed(1));
        assert_eq!(t.doom_and_close(&range), vec![1], "closed twice");
        for mode in [LockMode::Shared, LockMode::Exclusive] {
            assert!(matches!(
                t.acquire(2, &w, &c, mode, true, true),
                Acquire::Closed
            ));
        }
        assert!(matches!(
            t.acquire_insert_probe(2, &w, &c, LockMode::Shared, true, true)
                .0,
            Acquire::Closed
        ));
        let mut new = Vec::new();
        assert_eq!(
            t.acquire_run(2, &w, [&a, &c, &z], LockMode::Exclusive, &mut new),
            1,
            "a run stops at the closed key"
        );
        assert!(granted(&t.acquire(
            2,
            &w,
            &z,
            LockMode::Exclusive,
            true,
            true
        )));
        // A prepared transaction's lock is restored; the doomed holder isn't
        // counted as a conflict.
        assert!(t.restore_exclusive(3, &w, &c).is_empty());
        t.reopen(&range);
        assert!(t.is_closed(&c), "closed twice, reopened once");
        t.reopen(&range);
        assert!(!t.is_closed(&c));
        assert!(matches!(
            t.acquire(2, &w, &c, LockMode::Exclusive, false, true),
            Acquire::WouldWait
        ));
        t.release_all(3);
        t.release_all(1);
        assert!(granted(&t.acquire(
            2,
            &w,
            &c,
            LockMode::Exclusive,
            false,
            true
        )));
    }

    /// Ids are unique across a leadership change and a restart: a block
    /// held under an older epoch is dropped, never handed out again.
    #[test]
    fn id_blocks_never_reuse_an_id_across_leaders_and_restarts() {
        let dir = TempDir::new("ids");
        let mut seen = std::collections::BTreeSet::new();
        {
            let e = open(&dir);
            let count = Arc::new(Count(AtomicUsize::new(0)));
            e.on_leader_change(count.clone());
            let ids = IdBlocks::new(e.clone(), counter(7), 10);
            for _ in 0..25 {
                assert!(seen.insert(ids.next().unwrap()));
            }
            assert_eq!(e.leader_epoch(UnitId(7)), 1);
            // Leadership leaves and comes back: the cached block goes.
            e.step_down(UnitId(7));
            assert_eq!(e.leader_epoch(UnitId(7)), 0);
            assert!(ids.next().is_err());
            let epoch = e.lead(UnitId(7));
            assert!(epoch > 1);
            let first = ids.next().unwrap();
            assert_eq!(first, 31, "starts at the counter, past the dropped block");
            assert!(seen.insert(first));
            assert_eq!(count.0.load(Ordering::Relaxed), 2);
            // Another unit's leadership is its own.
            assert_eq!(e.leader_epoch(UnitId(8)), 1);
        }
        let e = open(&dir);
        let ids = IdBlocks::new(e, counter(7), 10);
        let next = ids.next().unwrap();
        assert_eq!(next, 41);
        assert!(seen.insert(next));
    }
}
