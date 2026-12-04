//! The deadlock detector across nodes: one per tenant, on the tenant's home
//! node (N2 M14, SE43).
//!
//! Each node's lock table lists the waits that involve a transaction with a
//! part on another node ([`super::LockTable::remote_edges`]). Every node
//! sends a tenant's detector the full set of its edges for that tenant
//! every period (50 ms) while it has any. This module is the detector's
//! state, with no I/O: the gateway's `DeadlockPeer`, the engine's
//! in-process harness and the simulator drive it.
//!
//! The rules that keep it from aborting a transaction outside a real cycle
//! when messages are lost, late or reordered:
//!
//! - a report replaces the node's whole set (not a delta), so a lost
//!   report is healed by the next one; a report with an older epoch than
//!   the last accepted is dropped;
//! - a node's edges expire [`DetectorConfig::expire_periods`] periods after
//!   its last report;
//! - a cycle counts only if every edge in it comes from a report of the
//!   current period ([`DetectorConfig::period_ms`]);
//! - a cycle made only of one node's edges is that node's local detector's
//!   (it breaks such a cycle when the last wait queues), never this one's;
//! - before aborting, the detector asks each edge's node to confirm the
//!   waiter still waits for the holder ([`Detector::resolve`]); it aborts
//!   only when every node says yes;
//! - a victim is not chosen again for a few periods, while the abort
//!   travels and the nodes withdraw its waits.
//!
//! The victim is the youngest transaction of the cycle by start time
//! ([`super::global::youngest`]; SE43, N2P-6).

use std::collections::{BTreeMap, HashMap, HashSet};

use super::global::{GlobalTxn, WaitEdge, youngest};

/// Detector settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DetectorConfig {
    /// How often nodes report, in milliseconds (`locks.remote_edge_ms`,
    /// 50): also the age a wait reaches before it is reported.
    pub period_ms: u64,
    /// A node's edges are dropped this many periods after its last report.
    pub expire_periods: u64,
}

impl Default for DetectorConfig {
    fn default() -> Self {
        Self {
            period_ms: 50,
            expire_periods: 3,
        }
    }
}

/// One edge of a cycle, with the node that reported it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CycleEdge {
    /// The node whose lock table holds the wait.
    pub node: u64,
    /// The waiting transaction.
    pub waiter: GlobalTxn,
    /// The transaction it waits for.
    pub holder: GlobalTxn,
    /// When the wait began, in the reporting node's clock's milliseconds.
    pub since_ms: u64,
}

/// A cycle the detector found, and the transaction it would abort.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// The cycle's edges, each waiter waiting for the next edge's waiter.
    pub cycle: Vec<CycleEdge>,
    /// The youngest member: the one to abort.
    pub victim: GlobalTxn,
}

impl Candidate {
    /// The nodes an abort of the victim goes to: its coordinator, and every
    /// node where it waits in this cycle (to end that wait now).
    #[must_use]
    pub fn abort_nodes(&self) -> Vec<u64> {
        let mut out = vec![self.victim.node];
        for e in &self.cycle {
            if e.waiter == self.victim && !out.contains(&e.node) {
                out.push(e.node);
            }
        }
        out
    }
}

/// Counters, for the gateway's metrics.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DetectorStats {
    /// Reports accepted.
    pub reports: u64,
    /// Reports dropped for an older epoch.
    pub stale_reports: u64,
    /// Cycles found among fresh edges.
    pub cycles: u64,
    /// Cycles left alone because a node didn't confirm an edge.
    pub unconfirmed: u64,
    /// Victims aborted.
    pub aborts: u64,
}

struct NodeReport {
    epoch: u64,
    at_ms: u64,
    edges: Vec<WaitEdge>,
}

/// One tenant's detector.
pub struct Detector {
    cfg: DetectorConfig,
    reports: BTreeMap<u64, NodeReport>,
    /// Recent victims and when they were chosen.
    victims: HashMap<GlobalTxn, u64>,
    stats: DetectorStats,
}

impl std::fmt::Debug for Detector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Detector")
            .field("nodes", &self.reports.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl Detector {
    /// An empty detector (a tenant's new home starts empty and fills within
    /// one period).
    #[must_use]
    pub fn new(cfg: DetectorConfig) -> Self {
        Self {
            cfg,
            reports: BTreeMap::new(),
            victims: HashMap::new(),
            stats: DetectorStats::default(),
        }
    }

    /// The settings.
    #[must_use]
    pub fn config(&self) -> DetectorConfig {
        self.cfg
    }

    /// The counters.
    #[must_use]
    pub fn stats(&self) -> DetectorStats {
        self.stats
    }

    fn expiry_ms(&self) -> u64 {
        self.cfg.period_ms.saturating_mul(self.cfg.expire_periods)
    }

    /// `node`'s full set of edges for this tenant, as of `epoch` (a number
    /// the node raises with each report), received at `now_ms`. Replaces
    /// what the node sent before; an empty set clears it. Returns false,
    /// changing nothing, for an epoch older than the node's last accepted
    /// one while that report is still live.
    pub fn report(&mut self, node: u64, epoch: u64, edges: Vec<WaitEdge>, now_ms: u64) -> bool {
        let expiry = self.expiry_ms();
        if let Some(r) = self.reports.get(&node)
            && epoch < r.epoch
            && now_ms.saturating_sub(r.at_ms) <= expiry
        {
            self.stats.stale_reports += 1;
            return false;
        }
        self.stats.reports += 1;
        // An empty set is kept (its epoch and time) until it expires, so a
        // late copy of an earlier report can't bring dead edges back.
        self.reports.insert(
            node,
            NodeReport {
                epoch,
                at_ms: now_ms,
                edges,
            },
        );
        true
    }

    /// Drops nodes' edges and victims older than the expiry.
    pub fn expire(&mut self, now_ms: u64) {
        let expiry = self.expiry_ms();
        self.reports
            .retain(|_, r| now_ms.saturating_sub(r.at_ms) <= expiry);
        self.victims
            .retain(|_, at| now_ms.saturating_sub(*at) <= expiry);
    }

    /// How many nodes have live edges here.
    #[must_use]
    pub fn nodes(&self) -> usize {
        self.reports
            .values()
            .filter(|r| !r.edges.is_empty())
            .count()
    }

    /// Whether the detector holds nothing (no report of any node, empty or
    /// not, and no recent victim): its tenant's entry can go.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.reports.is_empty() && self.victims.is_empty()
    }

    /// The cycles among this period's edges, each with its victim. A cycle
    /// made only of one node's edges, and any cycle through a recent victim,
    /// is left out. Once a victim is picked its edges are set aside, so one
    /// victim can break several cycles and each cycle gets one victim.
    #[must_use]
    pub fn candidates(&self, now_ms: u64) -> Vec<Candidate> {
        // waiter -> [(holder, node)], fresh edges only; and each edge's wait
        // start.
        let mut graph: HashMap<GlobalTxn, Vec<(GlobalTxn, u64)>> = HashMap::new();
        let mut since: HashMap<(GlobalTxn, GlobalTxn, u64), u64> = HashMap::new();
        for (&node, r) in &self.reports {
            if now_ms.saturating_sub(r.at_ms) > self.cfg.period_ms {
                continue;
            }
            for e in &r.edges {
                if self.victims.contains_key(&e.waiter) || self.victims.contains_key(&e.holder) {
                    continue;
                }
                let v = graph.entry(e.waiter).or_default();
                if !v.iter().any(|(h, n)| *h == e.holder && *n == node) {
                    v.push((e.holder, node));
                }
                since.insert((e.waiter, e.holder, node), e.since_ms);
            }
        }
        // Deterministic search order: each waiter's holders oldest first.
        for v in graph.values_mut() {
            v.sort_by_key(|(h, n)| (h.age_key(), *n));
        }
        let mut out = Vec::new();
        let mut removed: HashSet<GlobalTxn> = HashSet::new();
        // Deterministic order: oldest first.
        let mut starts: Vec<GlobalTxn> = graph.keys().copied().collect();
        starts.sort_by_key(GlobalTxn::age_key);
        loop {
            let mut found = None;
            for s in &starts {
                if removed.contains(s) {
                    continue;
                }
                if let Some(c) = Self::cycle_from(&graph, &removed, *s) {
                    found = Some(c);
                    break;
                }
            }
            let Some(mut cycle) = found else {
                break;
            };
            for e in &mut cycle {
                e.since_ms = since
                    .get(&(e.waiter, e.holder, e.node))
                    .copied()
                    .unwrap_or_default();
            }
            let members: Vec<GlobalTxn> = cycle.iter().map(|e| e.waiter).collect();
            let victim = youngest(&members).unwrap_or(members[0]);
            removed.insert(victim);
            let one_node = cycle.iter().all(|e| e.node == cycle[0].node);
            if !one_node {
                out.push(Candidate { cycle, victim });
            }
        }
        out
    }

    /// A cycle through `start` in `graph` (skipping `removed`), as its
    /// edges in order.
    fn cycle_from(
        graph: &HashMap<GlobalTxn, Vec<(GlobalTxn, u64)>>,
        removed: &HashSet<GlobalTxn>,
        start: GlobalTxn,
    ) -> Option<Vec<CycleEdge>> {
        // Depth-first, iterative: (txn, next edge index), and the edges
        // taken to reach each frame.
        let mut stack: Vec<(GlobalTxn, usize)> = vec![(start, 0)];
        let mut taken: Vec<CycleEdge> = Vec::new();
        let mut on_path: HashSet<GlobalTxn> = HashSet::from([start]);
        let mut done: HashSet<GlobalTxn> = HashSet::new();
        while let Some((t, i)) = stack.last_mut() {
            let edges = graph.get(t).map_or(&[][..], Vec::as_slice);
            if *i >= edges.len() {
                let (t, _) = stack.pop()?;
                on_path.remove(&t);
                done.insert(t);
                taken.pop();
                continue;
            }
            let (h, node) = edges[*i];
            *i += 1;
            if removed.contains(&h) {
                continue;
            }
            let from = *t;
            if h == start {
                taken.push(CycleEdge {
                    node,
                    waiter: from,
                    holder: h,
                    since_ms: 0,
                });
                return Some(taken);
            }
            if on_path.contains(&h) || done.contains(&h) {
                continue;
            }
            taken.push(CycleEdge {
                node,
                waiter: from,
                holder: h,
                since_ms: 0,
            });
            on_path.insert(h);
            stack.push((h, 0));
        }
        None
    }

    /// Notes that `victim` was aborted at `now_ms`: it is left out of
    /// cycles for the expiry, while nodes withdraw its waits.
    pub fn aborted(&mut self, victim: GlobalTxn, now_ms: u64) {
        self.victims.insert(victim, now_ms);
        self.stats.aborts += 1;
    }

    /// Finds this period's cycles, confirms each edge with `confirm` (true:
    /// the edge's node says its waiter still waits for its holder), and
    /// returns the cycles to abort, each noted as aborted. A cycle with an
    /// edge not confirmed is left alone: a lost or late "wait ended" must
    /// not cost a transaction outside a real cycle. The caller sends each
    /// candidate's abort to [`Candidate::abort_nodes`].
    pub fn resolve(
        &mut self,
        now_ms: u64,
        mut confirm: impl FnMut(&CycleEdge) -> bool,
    ) -> Vec<Candidate> {
        self.expire(now_ms);
        let mut out = Vec::new();
        for c in self.candidates(now_ms) {
            self.stats.cycles += 1;
            if c.cycle.iter().all(&mut confirm) {
                self.aborted(c.victim, now_ms);
                out.push(c);
            } else {
                self.stats.unconfirmed += 1;
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::keys::Ts;

    fn g(node: u64, id: u64, start: u64) -> GlobalTxn {
        GlobalTxn {
            node,
            id,
            start: Ts(start),
        }
    }

    fn e(waiter: GlobalTxn, holder: GlobalTxn) -> WaitEdge {
        WaitEdge {
            waiter,
            holder,
            key: Bytes::from_static(b"k"),
            insert: false,
            since_ms: 0,
        }
    }

    #[test]
    fn a_two_node_cycle_aborts_the_youngest() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b) = (g(1, 1, 10), g(2, 1, 20));
        // a waits on node 2 for b; b waits on node 1 for a.
        assert!(d.report(2, 1, vec![e(a, b)], 1_000));
        assert!(d.report(1, 1, vec![e(b, a)], 1_010));
        let got = d.resolve(1_020, |_| true);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].victim, b);
        assert_eq!(got[0].cycle.len(), 2);
        // The abort goes to b's coordinator (node 2) and to node 1, where b
        // waits.
        assert_eq!(got[0].abort_nodes(), vec![2, 1]);
        // Not chosen again while the abort travels.
        assert!(d.resolve(1_030, |_| true).is_empty());
        assert_eq!(d.stats().aborts, 1);
    }

    #[test]
    fn a_three_node_cycle_has_one_victim() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b, c) = (g(1, 5, 30), g(2, 6, 10), g(3, 7, 20));
        d.report(2, 1, vec![e(a, b)], 100);
        d.report(3, 1, vec![e(b, c)], 100);
        d.report(1, 1, vec![e(c, a)], 100);
        let got = d.resolve(120, |_| true);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].victim, a);
        assert_eq!(got[0].cycle.len(), 3);
    }

    #[test]
    fn a_stale_edge_never_completes_a_cycle() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b) = (g(1, 1, 10), g(2, 1, 20));
        d.report(2, 1, vec![e(a, b)], 1_000);
        d.report(1, 1, vec![e(b, a)], 1_100);
        // Node 2's edge is two periods old: no cycle counts.
        assert!(d.resolve(1_101, |_| true).is_empty());
        // Past the expiry it is gone altogether.
        d.expire(1_200);
        assert_eq!(d.nodes(), 1);
    }

    #[test]
    fn an_unconfirmed_edge_aborts_nobody() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b) = (g(1, 1, 10), g(2, 1, 20));
        d.report(2, 1, vec![e(a, b)], 1_000);
        d.report(1, 1, vec![e(b, a)], 1_000);
        // Node 1's wait ended (its "wait ended" report was lost).
        let got = d.resolve(1_010, |c| c.node != 1);
        assert!(got.is_empty());
        assert_eq!(d.stats().unconfirmed, 1);
        // Once confirmed, it goes.
        assert_eq!(d.resolve(1_020, |_| true).len(), 1);
    }

    #[test]
    fn reports_replace_and_older_epochs_are_dropped() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b) = (g(1, 1, 10), g(2, 1, 20));
        d.report(2, 5, vec![e(a, b)], 1_000);
        d.report(1, 5, vec![e(b, a)], 1_000);
        // Node 2's wait ended: an empty set clears it.
        assert!(d.report(2, 6, vec![], 1_010));
        // A late copy of the earlier report is dropped.
        assert!(!d.report(2, 5, vec![e(a, b)], 1_011));
        assert!(d.resolve(1_020, |_| true).is_empty());
        assert_eq!(d.stats().stale_reports, 1);
    }

    #[test]
    fn a_cycle_of_one_nodes_edges_is_left_to_its_local_detector() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b) = (g(1, 1, 10), g(1, 2, 20));
        d.report(1, 1, vec![e(a, b), e(b, a)], 1_000);
        assert!(d.resolve(1_010, |_| true).is_empty());
    }

    #[test]
    fn a_cycles_edges_carry_their_wait_start() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b) = (g(1, 1, 10), g(2, 1, 20));
        let mut ab = e(a, b);
        ab.since_ms = 900;
        let mut ba = e(b, a);
        ba.since_ms = 950;
        d.report(2, 1, vec![ab], 1_000);
        d.report(1, 1, vec![ba], 1_000);
        let got = d.resolve(1_010, |_| true);
        let mut since: Vec<u64> = got[0].cycle.iter().map(|c| c.since_ms).collect();
        since.sort_unstable();
        assert_eq!(since, vec![900, 950]);
    }

    #[test]
    fn a_chain_without_a_cycle_aborts_nobody() {
        let mut d = Detector::new(DetectorConfig::default());
        let (a, b, c) = (g(1, 1, 10), g(2, 1, 20), g(3, 1, 30));
        d.report(2, 1, vec![e(a, b)], 100);
        d.report(3, 1, vec![e(b, c)], 100);
        assert!(d.resolve(110, |_| true).is_empty());
    }

    #[test]
    fn independent_cycles_get_one_victim_each() {
        let mut d = Detector::new(DetectorConfig::default());
        // a<->b across nodes 1,2 and c<->d across nodes 3,4, independent.
        let (a, b, c, dd) = (g(1, 1, 10), g(2, 1, 20), g(3, 1, 30), g(4, 1, 40));
        d.report(2, 1, vec![e(a, b)], 100);
        d.report(1, 1, vec![e(b, a)], 100);
        d.report(4, 1, vec![e(c, dd)], 100);
        d.report(3, 1, vec![e(dd, c)], 100);
        let got = d.resolve(110, |_| true);
        let mut victims: Vec<GlobalTxn> = got.iter().map(|c| c.victim).collect();
        victims.sort_by_key(GlobalTxn::age_key);
        assert_eq!(victims, vec![b, dd]);
    }
}
