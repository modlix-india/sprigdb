//! Vector graphs' memory decisions, in the node memory governor's call
//! shape (agreed with the governor's builder: `crate::engine::memgov`).
//!
//! - A graph's steady memory comes from the engine's index pool
//!   (`Budgets::index`); past it, from the node while [`node_pressed_by`]
//!   says taking it leaves the reserve.
//! - A transient copy (a save's copy of the graph, a compaction's second
//!   graph) holds a [`Charge`] from [`transient`] for its whole life; no
//!   charge means no room: the copy waits and is tried again later.
//! - A graph holding memory past the pool is shed when
//!   [`caches_exhausted_and_pressed`] says nothing else can give room.
//!
//! Until the governor is in the node, these read the process's cgroup
//! limit (`sprig_common::memory::cgroup_limit`, else `MemTotal`) less its
//! resident size, and `MemAvailable`, whichever is tighter, against a
//! reserve of 15% of the limit (at least 512 MB, at most a quarter of the
//! limit): the governor's defaults. Unknown (not Linux): never pressed.

/// The reserve: share of the node's limit, percent.
const RESERVE_PCT: u64 = 15;
/// The reserve's least.
const RESERVE_MIN: u64 = 512 << 20;

/// The memory the process may still take: `(limit, available)`.
fn probe() -> Option<(u64, u64)> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let field = |name: &str| {
        meminfo
            .lines()
            .find(|l| l.starts_with(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<u64>().ok())
            .map(|kb| kb << 10)
    };
    let total = field("MemTotal:")?;
    let avail_host = field("MemAvailable:")?;
    let limit = sprig_common::memory::cgroup_limit().map_or(total, |l| l.min(total));
    let rss = sprig_common::memory::rss_bytes().unwrap_or(0);
    Some((limit, limit.saturating_sub(rss).min(avail_host)))
}

fn reserve(limit: u64) -> u64 {
    (limit * RESERVE_PCT / 100).max(RESERVE_MIN).min(limit / 4)
}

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
    probe().is_some_and(|(limit, avail)| avail.saturating_sub(extra) < reserve(limit))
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
    probe().is_some()
}

/// Whether the node is under memory pressure now.
pub(crate) fn node_pressed() -> bool {
    node_pressed_by(0)
}

/// Whether nothing else can give room and the node is still short (no
/// caches to shrink before the governor is in: pressure alone).
pub(crate) fn caches_exhausted_and_pressed() -> bool {
    node_pressed()
}

/// Room held for a transient copy, given back when dropped.
#[derive(Debug)]
pub(crate) struct Charge {
    bytes: u64,
}

impl Charge {
    /// Bytes held.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        // The governor's charge gives its bytes back here; nothing is held
        // before it is in.
        tracing::trace!(bytes = self.bytes, "transient memory given back");
    }
}

/// Room for a transient copy of `bytes`, or `None` when taking it would
/// leave less than the reserve.
pub(crate) fn transient(bytes: u64) -> Option<Charge> {
    (!node_pressed_by(bytes)).then_some(Charge { bytes })
}
