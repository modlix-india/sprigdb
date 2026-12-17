//! What each node holding standby learners tells its DC's controller about
//! their lag (N3 M18 step 4, SE2103), and how the controller reads it.
//!
//! ```text
//! /sprig/dc/<dc_id>/standby-lag/<raft id>   {at_ms, units: [{tenant, unit, lag_ms | null}]}
//! ```
//!
//! A node writes its record every [`PUBLISH`] for the units whose standby
//! copy in this DC (`standby-units/`) names it. `lag_ms` is the node's own
//! measure of its replica (`sprig_raft::Node::lead_lag`): `null` when the
//! replica hasn't caught up once (a new standby being seeded, a split's new
//! unit) or isn't there yet. `at_ms` is the node's wall clock when it
//! measured.
//!
//! The DC leader's `standby_lag` loop reads every record and, per unit
//! copy, takes the lag of its best standby in this DC as `lag_ms + (now -
//! at_ms)` (the lag can only have grown since, if nothing more arrived), or
//! unbounded with no record, a `null`, or a record older than
//! [`STALE_AFTER`] (the node stopped publishing: it may be gone).

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sprig_common::Result;
use sprig_meta::{Key, ListOpts, MetaStore, Op, Record};

use crate::units::UnitDescriptor;

/// How often a node publishes, and the controller looks.
pub const PUBLISH: Duration = Duration::from_secs(1);

/// A record older than this says nothing (three periods).
pub const STALE_AFTER: Duration = Duration::from_secs(3);

/// The prefix, in a DC tier, of the nodes' records.
pub const PREFIX: &str = "standby-lag/";

/// One standby replica's lag, as its node measured it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitLag {
    /// The tenant.
    pub tenant: u64,
    /// The unit.
    pub unit: u64,
    /// Milliseconds behind; `None`: not caught up once (unbounded).
    pub lag_ms: Option<u64>,
}

/// A node's record.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeLags {
    /// The node's wall clock when it measured, in ms since the epoch.
    pub at_ms: u64,
    /// Its standby replicas.
    pub units: Vec<UnitLag>,
}

/// The key of node `id`'s record in `store`'s DC tier.
///
/// # Errors
/// The tier's key error.
pub fn key(store: &dyn MetaStore, id: u64) -> Result<Key> {
    store.tier().key(&format!("{PREFIX}{id}"))
}

/// Writes node `id`'s record.
///
/// # Errors
/// The store's.
pub async fn publish(store: &dyn MetaStore, id: u64, lags: &NodeLags) -> Result<()> {
    let value = serde_json::to_vec(lags)
        .map_err(|e| sprig_common::SprigError::internal(format!("standby lag record: {e}")))?;
    store
        .txn(sprig_meta::Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key: key(store, id)?,
                value,
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await?;
    Ok(())
}

/// Every node's record in `store`'s DC tier, by raft id.
///
/// # Errors
/// The store's.
pub async fn read_all(store: &dyn MetaStore) -> Result<BTreeMap<u64, NodeLags>> {
    let prefix = store.tier().key(PREFIX)?;
    let mut out = BTreeMap::new();
    let mut opts = ListOpts {
        limit: 5_000,
        ..ListOpts::default()
    };
    loop {
        let page = store.list(&prefix, opts.clone()).await?;
        for kv in &page.kvs {
            let id = kv
                .key
                .as_str()
                .rsplit('/')
                .next()
                .and_then(|s| s.parse::<u64>().ok());
            if let (Some(id), Ok(r)) = (id, serde_json::from_slice::<NodeLags>(&kv.value)) {
                out.insert(id, r);
            }
        }
        match (page.more, page.kvs.last()) {
            (true, Some(last)) => {
                opts.at = Some(page.revision);
                opts.after = Some(last.key.clone());
            }
            _ => return Ok(out),
        }
    }
}

/// This DC's copies of descriptors of units homed in other DCs
/// (`standby-units/`, SE2101).
///
/// # Errors
/// The store's.
pub async fn standby_copies(store: &dyn MetaStore) -> Result<Vec<UnitDescriptor>> {
    let prefix = store.tier().key(crate::units::STANDBY_UNITS)?;
    let mut out = Vec::new();
    let mut opts = ListOpts {
        limit: 5_000,
        ..ListOpts::default()
    };
    loop {
        let page = store.list(&prefix, opts.clone()).await?;
        for kv in &page.kvs {
            if let Ok(r) = Record::<UnitDescriptor>::decode(&kv.value) {
                out.push(r.body);
            }
        }
        match (page.more, page.kvs.last()) {
            (true, Some(last)) => {
                opts.at = Some(page.revision);
                opts.after = Some(last.key.clone());
            }
            _ => return Ok(out),
        }
    }
}

/// One unit copy's lag as the controller sees it now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lag {
    /// Behind by this much: the published lag plus the record's age.
    Bounded {
        /// The lag as published.
        published: Duration,
        /// Plus the record's age: what the RPO check uses.
        now: Duration,
    },
    /// No standby here has caught up once, reports, or reports recently.
    Unbounded,
}

impl Lag {
    /// The lag the RPO check uses (`None`: unbounded).
    #[must_use]
    pub fn now(self) -> Option<Duration> {
        match self {
            Self::Bounded { now, .. } => Some(now),
            Self::Unbounded => None,
        }
    }

    /// Whether this is over `rpo`.
    #[must_use]
    pub fn over(self, rpo: Duration) -> bool {
        self.now().is_none_or(|l| l > rpo)
    }
}

/// The lag of unit copy `d`'s best standby in DC `here`, from the nodes'
/// records, at wall time `now_ms`.
#[must_use]
pub fn unit_lag(
    d: &UnitDescriptor,
    here: &str,
    records: &BTreeMap<u64, NodeLags>,
    now_ms: u64,
) -> Lag {
    let stale = u64::try_from(STALE_AFTER.as_millis()).unwrap_or(u64::MAX);
    let mut best: Option<(u64, u64)> = None;
    for s in d.standby.iter().filter(|s| s.dc == here) {
        let Some(r) = records.get(&s.node) else {
            continue;
        };
        let age = now_ms.saturating_sub(r.at_ms);
        if age > stale {
            continue;
        }
        let Some(lag) = r
            .units
            .iter()
            .find(|u| u.unit == d.unit && u.tenant == d.tenant)
            .and_then(|u| u.lag_ms)
        else {
            continue;
        };
        let now = lag.saturating_add(age);
        if best.is_none_or(|(_, b)| now < b) {
            best = Some((lag, now));
        }
    }
    match best {
        Some((published, now)) => Lag::Bounded {
            published: Duration::from_millis(published),
            now: Duration::from_millis(now),
        },
        None => Lag::Unbounded,
    }
}

/// Each tenant's worst unit lag over `copies` (this DC's standby copies).
#[must_use]
pub fn tenant_lags(
    copies: &[UnitDescriptor],
    here: &str,
    records: &BTreeMap<u64, NodeLags>,
    now_ms: u64,
) -> BTreeMap<u64, Vec<(u64, Lag)>> {
    let mut out: BTreeMap<u64, Vec<(u64, Lag)>> = BTreeMap::new();
    for d in copies
        .iter()
        .filter(|d| d.standby.iter().any(|s| s.dc == here))
    {
        out.entry(d.tenant)
            .or_default()
            .push((d.unit, unit_lag(d, here, records, now_ms)));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::units::ReplicaDc;
    use sprig_common::ids::DcId;
    use sprig_meta::{MemStore, Tier};
    use std::sync::Arc;

    fn copy(tenant: u64, unit: u64, standby: &[(u64, &str)]) -> UnitDescriptor {
        UnitDescriptor {
            tenant,
            unit,
            voters: vec![1, 2, 3],
            home: 1,
            standby: standby
                .iter()
                .map(|(n, dc)| ReplicaDc {
                    node: *n,
                    dc: (*dc).into(),
                })
                .collect(),
            ..UnitDescriptor::default()
        }
    }

    fn rec(at_ms: u64, units: &[(u64, u64, Option<u64>)]) -> NodeLags {
        NodeLags {
            at_ms,
            units: units
                .iter()
                .map(|(tenant, unit, lag_ms)| UnitLag {
                    tenant: *tenant,
                    unit: *unit,
                    lag_ms: *lag_ms,
                })
                .collect(),
        }
    }

    #[test]
    fn a_units_lag_is_its_best_fresh_standby_here_plus_the_records_age() {
        let d = copy(7, 70, &[(4, "dc-b"), (5, "dc-b"), (9, "dc-c")]);
        let mut r = BTreeMap::new();
        r.insert(4, rec(10_800, &[(7, 70, Some(900))]));
        r.insert(5, rec(10_500, &[(7, 70, Some(300))]));
        r.insert(9, rec(10_900, &[(7, 70, Some(1))]));
        assert_eq!(
            unit_lag(&d, "dc-b", &r, 11_000),
            Lag::Bounded {
                published: Duration::from_millis(300),
                now: Duration::from_millis(800)
            }
        );
        // n5 stale: n4's.
        assert_eq!(
            unit_lag(&d, "dc-b", &r, 13_600).now(),
            Some(Duration::from_millis(900 + 2_800))
        );
        // Both stale: unbounded.
        assert_eq!(unit_lag(&d, "dc-b", &r, 14_000), Lag::Unbounded);
    }

    #[test]
    fn a_standby_not_caught_up_or_not_reporting_is_unbounded() {
        let child = copy(7, 71, &[(4, "dc-b")]);
        let mut r = BTreeMap::new();
        r.insert(4, rec(10_000, &[(7, 70, Some(5)), (7, 71, None)]));
        assert_eq!(unit_lag(&child, "dc-b", &r, 10_100), Lag::Unbounded);
        assert!(Lag::Unbounded.over(Duration::from_secs(3_600)));
        let other = copy(8, 80, &[(6, "dc-b")]);
        assert_eq!(unit_lag(&other, "dc-b", &r, 10_100), Lag::Unbounded);
        let lags = tenant_lags(
            &[child, other, copy(9, 90, &[(4, "dc-c")])],
            "dc-b",
            &r,
            10_100,
        );
        assert_eq!(lags.keys().copied().collect::<Vec<_>>(), vec![7, 8]);
    }

    #[tokio::test]
    async fn records_round_trip_through_the_dc_tier() {
        let b: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Dc(DcId::new("dc-b").unwrap())));
        let r = rec(42, &[(7, 70, Some(12)), (7, 71, None)]);
        publish(b.as_ref(), 4, &r).await.unwrap();
        publish(b.as_ref(), 5, &NodeLags::default()).await.unwrap();
        let all = read_all(b.as_ref()).await.unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[&4], r);
    }

    #[tokio::test]
    async fn the_standby_copies_are_listed() {
        let b: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Dc(DcId::new("dc-b").unwrap())));
        let mut d = copy(7, 70, &[(4, "dc-b")]);
        d.generation = 2;
        crate::units::put_standby_copy(b.as_ref(), &d)
            .await
            .unwrap();
        let mut e = copy(8, 80, &[(5, "dc-b")]);
        e.generation = 1;
        crate::units::put_standby_copy(b.as_ref(), &e)
            .await
            .unwrap();
        let got = standby_copies(b.as_ref()).await.unwrap();
        assert_eq!(got.len(), 2);
        assert!(got.iter().any(|g| g.unit == 70 && g.standby[0].node == 4));
    }
}
