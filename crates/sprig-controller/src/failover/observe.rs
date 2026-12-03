//! What a DC publishes for the other DCs to reach it:
//! `/sprig/g/dc-observe/<dc>` ([`ObserveTargets`], kept current by each DC's
//! leader), and the reply of `Peer.Ping` ([`PeerPing`]). The latency
//! prober ([`crate::latency`]) pings every DC's controllers through them.
//! (The observers of the tenant DC failover decision went with it in P3
//! slice 13.)

use serde::{Deserialize, Serialize};
use sprig_common::Result;
use sprig_common::ids::DcId;
use sprig_meta::{Key, Tier, Versioned};

/// `dc-observe/<dc>` in the global tier.
///
/// # Errors
/// Internal never in practice.
pub fn targets_key(dc: &DcId) -> Result<Key> {
    Tier::Global.key(&format!("dc-observe/{dc}"))
}

/// One writer an observer probes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterTarget {
    /// The cluster.
    pub cluster: String,
    /// `host:port`, as other DCs reach it.
    pub addr: String,
    /// The writer's agent fences it when its permit lapses (managed
    /// clusters); external writers can't.
    pub self_fences: bool,
}

impl WriterTarget {
    /// `cluster/addr`, the form verdicts list.
    #[must_use]
    pub fn label(&self) -> String {
        format!("{}/{}", self.cluster, self.addr)
    }
}

/// What observers probe for one DC: `/sprig/g/dc-observe/<dc>`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ObserveTargets {
    /// Base URLs of the DC's controllers' internal service.
    #[serde(default)]
    pub controllers: Vec<String>,
    /// The writers of its clusters.
    #[serde(default)]
    pub writers: Vec<WriterTarget>,
}

impl Versioned for ObserveTargets {
    const V: u32 = 1;
}

/// `Peer.Ping`'s reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerPing {
    /// The answering controller's DC.
    pub dc_id: DcId,
    /// `dcs/<dc>.state` as it last read it.
    pub dc_state: String,
    /// The DC epoch of its lease.
    pub dc_epoch: u64,
    /// It would grant a valid permit now.
    pub permits_valid: bool,
    /// Writers it fenced itself (external clusters that allow it).
    #[serde(default)]
    pub fenced_writers: Vec<String>,
}
