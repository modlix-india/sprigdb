//! Vector graphs' memory decisions, in the node memory governor's call
//! shape (agreed with the governor's builder): each forwards to
//! [`crate::engine::memgov`] (SE890, SE897).
//!
//! - A graph's steady memory comes from the engine's index pool
//!   (`Budgets::index`), which under the governor asks for room (caches
//!   shrink first); past it, from the node while [`node_pressed_by`] says
//!   taking it leaves the governor's reserve.
//! - A transient copy (a save's copy of the graph, a compaction's second
//!   graph) holds a [`Charge`] from [`transient`] for its whole life; no
//!   charge means no room: the copy waits and is tried again later.
//! - A graph holding memory past the pool is shed when
//!   [`caches_exhausted_and_pressed`] says nothing else can give room.
//!
//! The reserve is the governor's (`memory.reserve_pct`, 15% of the
//! process's cgroup limit or the machine's, at least `memory.reserve_min_mb`
//! but at most a quarter of the limit). Unknown (not Linux): never pressed.
//! Tests steer it with [`super::PRESSED`] and [`super::ROOMY`] (`PRESSED`
//! wins).

use crate::engine::memgov;

/// Room held for a transient copy, given back when dropped.
pub(crate) use memgov::Charge;

/// Whether taking `extra` more bytes would leave less than the reserve
/// available. Unknown: no.
pub(crate) fn node_pressed_by(extra: u64) -> bool {
    #[cfg(test)]
    {
        if super::PRESSED.load(std::sync::atomic::Ordering::Relaxed) {
            return true;
        }
        if super::ROOMY.load(std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
    }
    memgov::node_pressed_by(extra)
}

/// Whether the node's limit and use are known (Linux): past the engine's
/// index budget a graph may only grow where they are.
pub(crate) fn node_known() -> bool {
    #[cfg(test)]
    if super::ROOMY.load(std::sync::atomic::Ordering::Relaxed)
        || super::PRESSED.load(std::sync::atomic::Ordering::Relaxed)
    {
        return true;
    }
    memgov::node_known()
}

/// Whether the node is under memory pressure now.
pub(crate) fn node_pressed() -> bool {
    node_pressed_by(0)
}

/// Whether nothing else can give room and the node is still short: under
/// the governor, every cache at its floor and the node under pressure;
/// without one (tools, tests that open no node engine), pressure alone.
pub(crate) fn caches_exhausted_and_pressed() -> bool {
    #[cfg(test)]
    if super::PRESSED.load(std::sync::atomic::Ordering::Relaxed) {
        return true;
    }
    if sprig_common::memgov::global().is_some() {
        memgov::caches_exhausted_and_pressed()
    } else {
        node_pressed()
    }
}

/// Room for a transient copy of `bytes`, or `None` when there is none even
/// after the caches before the index pool shrank (without a governor: when
/// taking it would leave less than the reserve).
pub(crate) fn transient(bytes: u64) -> Option<Charge> {
    #[cfg(test)]
    {
        if super::PRESSED.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        if super::ROOMY.load(std::sync::atomic::Ordering::Relaxed) {
            return Some(Charge::none());
        }
    }
    memgov::transient(bytes)
}
