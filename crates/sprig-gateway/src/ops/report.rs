//! The node's unit and replication gauges, every 5 s:
//!
//! | Metric | Meaning |
//! |---|---|
//! | `sprig_node_units` | engine units this node holds a replica of |
//! | `sprig_node_leaders` | units it leads |
//! | `sprig_node_units_under_replicated` | units it leads with a voter on a lost node, a voter its log can't reach, or fewer than three voters where the cluster has three nodes |
//! | `sprig_node_units_leaderless` | units it holds with no leader known |
//! | `sprig_node_apply_queue_entries` | committed but not yet applied entries, summed over its units |
//! | `sprig_node_replication_lag_entries` | the largest gap, over the units it leads, between the commit index and a voter's matched index |
//! | `sprig_node_state` | 1 for this node's registry state (`state` label) |
//! | `sprig_node_snapshot_bytes_sent_total` | unit snapshot bytes this node sent in chunks |
//! | `sprig_node_snapshot_bytes_received_total` | unit snapshot bytes this node received in chunks |
//! | `sprig_node_snapshots_built_total` | unit snapshots this node built off its Raft driver thread |
//! | `sprig_node_snapshot_restore_failures_total` | snapshots this node received and could not restore (each refused and asked for again) |
//! | `sprig_node_leadership_requests_declined_total` | requests for a unit's leadership this node, leading it, declined because the asking replica lagged or needed a snapshot (SE826) |
//! | `sprig_node_stale_snapshots_refused_total` | unit snapshots this node refused because they were taken before its replica's removal from the unit (a replica added back; SE1104) |
//! | `sprig_node_log_bytes` | payload bytes of the units' Raft logs held here, in memory or on disk (SE1151) |
//! | `sprig_node_log_held_bytes` | of those, the bytes above an observer's floor and below the applied index, by the floor's family (`holder`: `backup`, `changes`, `streams`, `ai/ft`, `ai/vec`, ...): what that observer keeps that a checkpoint could otherwise trim (SE1151) |
//! | `sprig_backup_archive_stalled_units` | units this node leads whose archive failed its last pass (the backup location unreachable or failing): their log is held until it uploads, up to a bound (SE1161) |
//! | `sprig_backup_archive_floors_let_go_total` | archive floors moved to the applied index past their bound, leaving a gap in the archive until a new backup (`role`: `leader`, its archive stalled, SE1161; `follower`, no archive head read, SE1150) |
//! | `sprig_node_lease_drops_total` | leader leases dropped before their end, by `cause`: `peer_offset`, `tsc`, `boottime`, `realtime` (this node's clock was found to have stood still, a VM stopped and resumed: every lease of the node at once, counted once per stop; SE1821, SE1822) or `higher_term` (a message of a newer term arrived for a unit it led, per unit; SE1823). A healthy cluster shows none |
//! | `sprig_node_reads_total` | reads this node answered as a unit's leader, by `path`: `lease` (under its lease) or `read_index` (after confirming its leadership with a quorum) |
//! | `sprig_node_lease_renewals_total` | times a unit leader here found its lease holding again and published it for the lock-free read check |
//! | `sprig_node_counting_clock` | 1 when a steady cycle counter that keeps counting while the VM is stopped watches this node's clock (x86 TSC), else 0: then `replication.lease_ms_uncounted` applies (SE1821) |
//!
//! The same loop applies `replication.snapshot_mb_per_second` and
//! `replication.lease_reads` to the node's Raft driver.
//!
//! Per-unit series are not exported (tens of thousands of units per node);
//! `sprigctl unit list` shows any one unit.

use std::time::Duration;

use sprig_settings::{Apply, HardBounds, Scopes, Setting};

use super::nodes;
use crate::node_engine;

/// `replication.snapshot_mb_per_second`: how fast this node sends unit
/// snapshots (new copies, lagging ones) over all its transfers.
pub static SNAPSHOT_MB_PER_SECOND: Setting<u64> = Setting {
    key: "replication.snapshot_mb_per_second",
    default: 160,
    scopes: Scopes::PROCESS,
    hard: HardBounds::range(0, 100_000),
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "MB per second a node sends unit snapshots at, over all its transfers (0: no limit)",
};
sprig_settings::register!(SNAPSHOT_MB_PER_SECOND);

/// `replication.lease_reads`: leaders answer reads under their lease (SE1821).
pub static LEASE_READS: Setting<bool> = Setting {
    key: "replication.lease_reads",
    default: true,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "Unit leaders answer reads under their lease, without asking the other replicas; off: every read confirms leadership with a quorum first (ReadIndex, about one network round trip). Turn off on hosts that stop or live-migrate VMs: a resumed guest's clock doesn't count the stop, and until a peer's message reaches it a resumed leader may answer from a lease that ran out",
};
sprig_settings::register!(LEASE_READS);

/// Overrides [`LEASE_READS`] when set to `on` or `off`.
pub const LEASE_READS_VAR: &str = "SPRIGDB_ENGINE_RAFT_LEASE_READS";

/// Whether leaders here answer reads under their lease: [`LEASE_READS_VAR`]
/// when set, else the setting.
pub(crate) fn lease_reads() -> bool {
    match std::env::var(LEASE_READS_VAR)
        .ok()
        .as_deref()
        .map(str::trim)
    {
        Some(v) if v.eq_ignore_ascii_case("on") || v == "1" || v.eq_ignore_ascii_case("true") => {
            true
        }
        Some(v) if v.eq_ignore_ascii_case("off") || v == "0" || v.eq_ignore_ascii_case("false") => {
            false
        }
        _ => super::setting(&LEASE_READS),
    }
}

/// `replication.lease_ms_uncounted`: the longest a unit leader uses its
/// lease while no counting second clock watches its clock (SE1821).
pub static LEASE_MS_UNCOUNTED: Setting<u64> = Setting {
    key: "replication.lease_ms_uncounted",
    default: 0,
    scopes: Scopes::PROCESS,
    hard: HardBounds::range(0, 800),
    apply: Apply::Live,
    operator_only: true,
    owner: 61,
    doc: "Milliseconds a unit leader answers reads under its lease after a majority last accepted its message, on a node whose clock no counting second clock watches (no steady x86 cycle counter: arm64 hosts, for one); 0: the whole usable lease (800 ms). A VM its host stops and resumes, that no other node's message reaches, may answer from a lapsed lease for this long at most; reads past it confirm leadership with a quorum (ReadIndex)",
};
sprig_settings::register!(LEASE_MS_UNCOUNTED);

/// Overrides [`LEASE_MS_UNCOUNTED`] when set to a number of milliseconds.
pub const LEASE_MS_UNCOUNTED_VAR: &str = "SPRIGDB_ENGINE_RAFT_LEASE_MS_UNCOUNTED";

/// [`LEASE_MS_UNCOUNTED`] (or its variable) as the Raft node takes it.
pub(crate) fn lease_uncounted() -> Option<Duration> {
    let ms = std::env::var(LEASE_MS_UNCOUNTED_VAR)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or_else(|| super::setting(&LEASE_MS_UNCOUNTED))
        .min(800);
    (ms > 0).then(|| Duration::from_millis(ms))
}

/// `engine.commit_batching`: single-unit commits batch at their unit's
/// commit latch (SE980). `SPRIG_COMMIT_BATCHING=on|off` overrides it.
pub static COMMIT_BATCHING: Setting<bool> = Setting {
    key: "engine.commit_batching",
    default: sprig_engine::txn::COMMIT_BATCHING_DEFAULT,
    scopes: Scopes::PROCESS,
    hard: HardBounds::NONE,
    apply: Apply::Live,
    operator_only: true,
    owner: 57,
    doc: "Single-unit commits wait in their unit's queue and one committer commits a batch of them under one latch hold, in order (off: each commit takes the latch itself)",
};
sprig_settings::register!(COMMIT_BATCHING);

/// Applies `engine.commit_batching` to the node's engine, unless the
/// environment overrides it.
fn commit_batching() {
    if sprig_engine::txn::commit_batching_override().is_some() {
        return;
    }
    if let Ok(e) = node_engine::engine() {
        e.txn_shared()
            .set_commit_batching(super::setting(&COMMIT_BATCHING));
    }
}

/// Applies `replication.snapshot_mb_per_second` to the Raft node and
/// exports its snapshot counters.
#[allow(clippy::cast_precision_loss)]
fn snapshots() {
    let Some(raft) = node_engine::engine_raft() else {
        return;
    };
    let node = raft.node();
    let mb = super::setting(&SNAPSHOT_MB_PER_SECOND);
    node.set_snapshot_rate(mb.saturating_mul(1 << 20));
    let leases = lease_reads();
    if node.lease_reads() != leases {
        tracing::info!(on = leases, "replication.lease_reads");
        node.set_lease_reads(leases);
    }
    node.set_lease_uncounted(lease_uncounted());
    if let Some(dir) = nodes::directory() {
        node.set_whole_snapshot_peers(whole_snapshot_peers(&dir.all()));
    }
    let s = node.stats();
    metrics::counter!("sprig_node_snapshot_bytes_sent_total").absolute(s.snapshot_bytes_sent);
    metrics::counter!("sprig_node_snapshot_bytes_received_total")
        .absolute(s.snapshot_bytes_received);
    metrics::counter!("sprig_node_snapshots_built_total").absolute(s.snapshots_built);
    metrics::counter!("sprig_node_snapshot_restore_failures_total")
        .absolute(s.snapshot_restore_failures);
    metrics::counter!("sprig_node_leadership_requests_declined_total")
        .absolute(s.leadership_requests_declined);
    metrics::counter!("sprig_node_stale_snapshots_refused_total")
        .absolute(s.stale_snapshots_refused);
    metrics::counter!("sprig_node_snapshot_transfers_resumed_total")
        .absolute(s.snapshot_transfers_resumed);
    metrics::counter!("sprig_node_snapshot_bytes_resumed_total").absolute(s.snapshot_bytes_resumed);
    for (i, cause) in ["peer_offset", "higher_term", "tsc", "boottime", "realtime"]
        .into_iter()
        .enumerate()
    {
        metrics::counter!("sprig_node_lease_drops_total", "cause" => cause)
            .absolute(s.lease_drops[i]);
    }
    metrics::counter!("sprig_node_reads_total", "path" => "lease").absolute(s.lease_reads);
    metrics::counter!("sprig_node_reads_total", "path" => "read_index").absolute(s.index_reads);
    metrics::counter!("sprig_node_lease_renewals_total").absolute(s.lease_publishes);
    metrics::gauge!("sprig_node_counting_clock").set(if node.counting_clock() { 1.0 } else { 0.0 });
}

/// The nodes a leader here sends snapshots whole, inside their message:
/// those whose record says their build can't take chunks (a rolling
/// upgrade from a build before chunked snapshots). A node with no record
/// known here yet gets chunks: a node writes its record when it starts.
fn whole_snapshot_peers(
    all: &std::collections::BTreeMap<u64, sprig_catalog::units::NodeRecord>,
) -> Vec<u64> {
    all.values()
        .filter(|n| !n.is_lost() && !n.takes_snapshot_chunks())
        .map(|n| n.id)
        .collect()
}

/// One count of the node's units.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct UnitCounts {
    /// Units held here.
    pub units: u64,
    /// Units led here.
    pub leaders: u64,
    /// Units led here short of copies.
    pub under_replicated: u64,
    /// Units held here with no leader known.
    pub leaderless: u64,
    /// Committed minus applied, summed.
    pub apply_queue: u64,
    /// The largest leader-to-voter gap over units led here.
    pub max_lag: u64,
}

/// Counts this node's units now.
#[must_use]
pub fn count() -> UnitCounts {
    let Some(raft) = node_engine::engine_raft() else {
        return UnitCounts::default();
    };
    let node = raft.node();
    let mut c = UnitCounts::default();
    for g in node.groups() {
        if g >= sprig_engine::NODE_UNIT.0 {
            continue;
        }
        let Some(st) = node.status(g) else { continue };
        c.units += 1;
        c.apply_queue += st.committed.saturating_sub(st.applied);
        if st.leader.is_none() {
            c.leaderless += 1;
        }
        if !st.is_leader {
            continue;
        }
        c.leaders += 1;
        let mut short = st.voters.len() < 3 && g != 0;
        for v in &st.voters {
            if *v == node.id() {
                continue;
            }
            let m = node.matched(g, *v).unwrap_or(0);
            let lag = st.committed.saturating_sub(m);
            c.max_lag = c.max_lag.max(lag);
            if nodes::is_lost(*v) {
                short = true;
            }
        }
        if short {
            c.under_replicated += 1;
        }
    }
    c
}

/// The node's units' Raft logs: payload bytes held, and the bytes each
/// family of observer floors keeps above it (SE1151).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LogCounts {
    /// Payload bytes of every unit's log held here.
    pub bytes: u64,
    /// Bytes kept by a floor below the applied index, per floor family.
    pub held: std::collections::BTreeMap<String, u64>,
    /// Led units whose archive failed its last pass (SE1161).
    pub archive_stalled: u64,
}

/// Counts what the node's units' logs hold now.
#[must_use]
pub fn log_counts() -> LogCounts {
    let Some(raft) = node_engine::engine_raft() else {
        return LogCounts::default();
    };
    let node = raft.node();
    let eng = node_engine::engine().ok();
    let stalls = crate::backup::archive_stalls();
    let mut c = LogCounts {
        archive_stalled: stalls.iter().filter(|s| s.passes > 0).count() as u64,
        ..LogCounts::default()
    };
    for g in node.groups() {
        let applied = node.applied(g);
        let Some(l) = node_engine::unit_log(node, eng.as_ref(), g, applied, &stalls) else {
            continue;
        };
        c.bytes += l.bytes;
        if let Some(h) = &l.held_by {
            *c.held
                .entry(node_engine::floor_family(h).to_owned())
                .or_default() += l.held_bytes;
        }
    }
    c
}

#[allow(clippy::cast_precision_loss)]
pub(super) fn start(stop: sprig_common::CancellationToken) {
    tokio::spawn(async move {
        let mut last_state = String::new();
        let mut holders: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
            let c = tokio::task::spawn_blocking(count).await.unwrap_or_default();
            snapshots();
            commit_batching();
            metrics::gauge!("sprig_node_units").set(c.units as f64);
            metrics::gauge!("sprig_node_leaders").set(c.leaders as f64);
            metrics::gauge!("sprig_node_units_under_replicated").set(c.under_replicated as f64);
            metrics::gauge!("sprig_node_units_leaderless").set(c.leaderless as f64);
            metrics::gauge!("sprig_node_apply_queue_entries").set(c.apply_queue as f64);
            metrics::gauge!("sprig_node_replication_lag_entries").set(c.max_lag as f64);
            let l = tokio::task::spawn_blocking(log_counts)
                .await
                .unwrap_or_default();
            metrics::gauge!("sprig_node_log_bytes").set(l.bytes as f64);
            for gone in holders.iter().filter(|h| !l.held.contains_key(*h)) {
                metrics::gauge!("sprig_node_log_held_bytes", "holder" => gone.clone()).set(0.0);
            }
            for (h, b) in &l.held {
                metrics::gauge!("sprig_node_log_held_bytes", "holder" => h.clone()).set(*b as f64);
            }
            holders = l.held.into_keys().collect();
            metrics::gauge!("sprig_backup_archive_stalled_units").set(l.archive_stalled as f64);
            let (led, followed) = crate::backup::archive_floors_let_go();
            metrics::counter!("sprig_backup_archive_floors_let_go_total", "role" => "leader")
                .absolute(led);
            metrics::counter!("sprig_backup_archive_floors_let_go_total", "role" => "follower")
                .absolute(followed);
            let state = nodes::state_of(nodes::me()).unwrap_or_default();
            if state != last_state {
                if !last_state.is_empty() {
                    metrics::gauge!("sprig_node_state", "state" => last_state.clone()).set(0.0);
                }
                if !state.is_empty() {
                    metrics::gauge!("sprig_node_state", "state" => state.clone()).set(1.0);
                }
                last_state = state;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use sprig_catalog::units::NodeRecord;

    fn node(id: u64, state: &str, features: &[&str]) -> NodeRecord {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "gateway_id": format!("gw{id}"),
            "addr": "127.0.0.1",
            "state": state,
            "raft_features": features,
        }))
        .expect("a node record")
    }

    /// Nodes whose record names no chunked snapshots (an older build, or a
    /// record written before the feature list existed) get snapshots whole;
    /// lost nodes get none at all.
    #[test]
    fn nodes_of_an_older_build_get_snapshots_whole() {
        let chunks = sprig_catalog::units::RAFT_SNAPSHOT_CHUNKS;
        let all: BTreeMap<u64, NodeRecord> = [
            node(1, "active", &[chunks]),
            node(2, "active", &[]),
            node(3, "draining", &["something-else"]),
            node(4, "dead", &[]),
        ]
        .into_iter()
        .map(|n| (n.id, n))
        .collect();
        assert_eq!(super::whole_snapshot_peers(&all), vec![2, 3]);
        // The field round-trips; an old record without it reads as none.
        let old: NodeRecord = serde_json::from_value(serde_json::json!({
            "id": 5, "gateway_id": "gw5", "addr": "a", "state": "active"
        }))
        .expect("an old record");
        assert!(!old.takes_snapshot_chunks());
        let back: NodeRecord =
            serde_json::from_str(&serde_json::to_string(&all[&1]).expect("json")).expect("back");
        assert!(back.takes_snapshot_chunks());
    }
}
