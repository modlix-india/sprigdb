//! Data centres in the simulator (seam D5, SE2109): sites, each with its
//! own etcd tier, WAN links between them, DC-wide faults, and the engine
//! nodes of [`super::repl`] placed in them.
//!
//! # The model
//!
//! - **Sites.** Each [`Site`] is a data centre `dc-<name>` holding engine
//!   nodes (voters and learners of every unit, [`ReplCluster`]'s nodes
//!   `n<id>`), a controller `ctl-<name>` and the DC tier of etcd
//!   `etcd-<name>` (a [`SimEtcd`] of its own, `/sprig/dc/dc-<name>/`), so a
//!   DC cut off or frozen loses its tier with it.
//! - **The global tier** (`/sprig/g/`) is the world's etcd (`etcd`). In a
//!   real installation it is a quorum spread over three sites, so it
//!   survives the loss of any one: here it is one store that every site
//!   not cut off reaches, at the round trip to that site's nearest other
//!   site. A DC cut cuts the DC from it too.
//! - **WAN links.** [`DcSimConfig::wan`] gives a round trip per pair of
//!   sites; every node of one site reaches every node of the other at half
//!   of it each way, plus up to [`DcSimConfig::wan_jitter`]
//!   ([`SimNet::set_link`]). Nodes of one site use the network's default
//!   link.
//! - **DC leases.** Each controller runs the real [`DcLease`] against the
//!   global tier, as a DC's controllers do (`dc-leases/dc-<name>`), with
//!   [`DcSimConfig::lease`]'s TTL and fence lead.
//! - **Faults** ([`DcTopology::plan`]): a DC cut off (both ways or one way)
//!   and returning, a whole DC frozen with its clocks stopped (every node
//!   of the site, its controller and its tier, as a hypervisor stopping
//!   every VM of the DC), a whole DC's engine nodes killed at once (a power
//!   loss; they restart), single nodes killed, paused or skewed, and a WAN
//!   link degraded.
//!
//! # What a run checks today
//!
//! - every [`ReplCluster`] invariant over every replica in every DC:
//!   consistent cuts (on voters and learners), every acknowledged commit
//!   on every replica after healing, replicas converging;
//! - **a controller grants a valid permit only while its DC lease exists
//!   in the global tier** (checked against the global store itself, on
//!   what [`DcLease::grant`] answers a holder), a thaw included: with
//!   confirmed grants ([`DcLeaseOpts::confirm`], SE2104, on by default
//!   here) a thawed controller grants nothing on its pre-freeze view.
//!   With [`DcSimConfig::thaw_strict`] off (and grants not confirmed) the
//!   overruns right after a thaw are counted instead of failed
//!   ([`DcRunStats::frozen_overruns`], [`DcRunStats::max_frozen_overrun`]),
//!   as before SE2104;
//! - **the DC fence at the unit** ([`DcSimConfig::fence`], SE2104): every
//!   engine node holds a permit of its DC's controller over the simulated
//!   network, linked to its Raft node's write fence, and no commit is
//!   acknowledged by a node of a DC whose lease the global tier no longer
//!   holds. The one window excused, and measured
//!   ([`DcRunStats::fence_residual_acks`], [`DcRunStats::fence_residual_max`]),
//!   is a node frozen with its whole DC, its clocks stopped: until up to
//!   `ttl/2` after the thaw its permit looks valid to it, unless a peer's
//!   frame, a counting clock ([`ReplSimConfig::counting_clock`]) or its wall
//!   clock shows the stop. No other DC can take a unit over before step 7
//!   (SE2105), so a write acknowledged there conflicts with none
//!   ([`DcRunStats::fence_conflicting_acks`] is 0 by construction until
//!   then: the hook steps 6–7 fill in);
//! - **a DC that returns takes its lease back**: after healing, every
//!   controller grants valid permits again and its tier holds its record.
//!
//! # Extension points (n3-m18 steps 5–8, n3-m19, n3-m20)
//!
//! `sim_dc_failover` builds on this module rather than beside it:
//!
//! - **Permits at the node (step 5, D4):** a `PermitHolder` per engine node
//!   renewed from [`DcSim::lease`] of its site over the simulated network
//!   (a `PermitSource` calling across [`SimNet::transit`]), gating
//!   [`ReplCluster`]'s writers; the invariant "no write acknowledged by a
//!   DC outside its time as home" reads [`DcSim::acks`]-style records kept
//!   by those writers.
//! - **Standby copies of descriptors (D2):** [`DcSim::tier`] is each DC's
//!   store; a standby loop writes there.
//! - **The global decision and promotion (steps 6–7):** a global leader
//!   elected on [`DcSim::global`], observers on each site's controller
//!   node, promotion of a learner ([`DcTopology::learners`]) into a new
//!   incarnation of its group.
//! - **The returning DC (step 8):** [`FaultKind::Partition`] of a site
//!   healing is the return; quarantine and the extract check go after
//!   [`DcSim::check`]'s convergence.
//! - **Zero-loss tenants (n3-m19):** sites with one voter each
//!   (`Site::new("a", 1, 0)`, ...); **regions (n3-m20):** a site per DC,
//!   region tags on top.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_common::ids::DcId;
use sprig_common::time::Clock;
use sprig_meta::bootstrap::DcRecord;
use sprig_meta::dclease::{DcLease, DcLeaseOpts, DcLeaseRecord, dc_key, lease_key};
use sprig_meta::permit::{Permit, PermitRequest, PermitSource};
use sprig_meta::{Consistency, MetaStore, Op, Record, Tier, Txn};
use sprig_raft::NodeId;

use super::raft::name;
use super::repl::{PermitHook, ReplCluster, ReplRunStats, ReplSimConfig};
use super::{
    ETCD_NODE, FaultKind, FaultPlan, NodeState, PlannedFault, SimEtcd, SimNet, SimResult, SimRng,
    World,
};
use crate::faults::{LinkFault, Node};

/// One simulated data centre.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Site {
    /// Short name (`a`); the DC's id is `dc-<name>`.
    pub name: String,
    /// Engine nodes here that vote in every unit.
    pub voters: u64,
    /// Engine nodes here that hold every unit as learners.
    pub learners: u64,
}

impl Site {
    /// Site `name` with `voters` voting and `learners` learning engine
    /// nodes.
    #[must_use]
    pub fn new(name: &str, voters: u64, learners: u64) -> Self {
        Self {
            name: name.to_owned(),
            voters,
            learners,
        }
    }

    /// The DC's id, `dc-<name>`.
    #[must_use]
    pub fn dc(&self) -> String {
        format!("dc-{}", self.name)
    }

    /// The DC's id as a [`DcId`].
    ///
    /// # Panics
    /// The name doesn't make a valid DC id (lower-case letters, digits and
    /// `-`).
    #[must_use]
    pub fn dc_id(&self) -> DcId {
        DcId::new(self.dc()).unwrap_or_else(|e| panic!("site {}: {e}", self.name))
    }
}

/// The simulated installation's shape, its workload and its faults.
#[derive(Debug, Clone)]
pub struct DcSimConfig {
    /// The data centres, in order (node ids are given in this order).
    pub sites: Vec<Site>,
    /// The round trip between two sites, per pair of site names (either
    /// order). A pair not listed: no WAN delay.
    pub wan: Vec<(String, String, Duration)>,
    /// Up to this much more per message on a WAN link.
    pub wan_jitter: Duration,
    /// The engine workload; its `nodes`, voters and learners come from the
    /// sites.
    pub repl: ReplSimConfig,
    /// Faults in a random plan.
    pub faults: usize,
    /// Whole-DC freezes (clocks stopped) in random plans.
    pub freezes: bool,
    /// Each DC's lease, kept by its controller on the global tier.
    pub lease: DcLeaseOpts,
    /// A valid permit granted past the DC lease after a thaw fails the run
    /// too (the lead's N3P-8 item, SE2104), instead of being counted.
    pub thaw_strict: bool,
    /// DC permits at every engine node, and the fence at the unit (SE2104).
    pub fence: bool,
}

impl Default for DcSimConfig {
    /// Three sites as n3-m18's gate has them: home `a` with three voters,
    /// standby `b` with two learners, witness `w` with only its controller
    /// and tier; round trips a–b 30 ms, a–w 60 ms, b–w 80 ms (the N3 OCI
    /// window's delays); a 3 s DC lease with a 1 s fence lead, so DC cuts
    /// of a few seconds both outlive it and don't.
    fn default() -> Self {
        let ms = Duration::from_millis;
        Self {
            sites: vec![
                Site::new("a", 3, 0),
                Site::new("b", 0, 2),
                Site::new("w", 0, 0),
            ],
            wan: vec![
                ("a".into(), "b".into(), ms(30)),
                ("a".into(), "w".into(), ms(60)),
                ("b".into(), "w".into(), ms(80)),
            ],
            wan_jitter: ms(2),
            repl: ReplSimConfig {
                workload: Duration::from_secs(24),
                ..ReplSimConfig::default()
            },
            faults: 6,
            freezes: true,
            lease: DcLeaseOpts {
                confirm: true,
                ..DcLeaseOpts::new(Duration::from_secs(3), Duration::from_secs(1))
            },
            thaw_strict: true,
            fence: false,
        }
    }
}

/// Where everything is: the sites' engine nodes, controllers and tiers.
#[derive(Debug, Clone)]
pub struct DcTopology {
    sites: Vec<Site>,
    /// Engine node ids per site, voters first.
    ids: Vec<Vec<NodeId>>,
    voters: Vec<NodeId>,
    learners: Vec<NodeId>,
    /// Round trips by site index pair (low, high).
    wan: BTreeMap<(usize, usize), Duration>,
}

impl DcTopology {
    /// The topology of `cfg`: engine node ids 1, 2, ... given site by site,
    /// each site's voters before its learners.
    ///
    /// # Panics
    /// Two sites share a name, a WAN pair names an unknown site, or no site
    /// has a voter.
    #[must_use]
    pub fn new(cfg: &DcSimConfig) -> Self {
        let mut next = 1;
        let (mut ids, mut voters, mut learners) = (Vec::new(), Vec::new(), Vec::new());
        for (i, s) in cfg.sites.iter().enumerate() {
            assert!(
                cfg.sites[..i].iter().all(|o| o.name != s.name),
                "two sites named {}",
                s.name
            );
            let mut here = Vec::new();
            for _ in 0..s.voters {
                voters.push(next);
                here.push(next);
                next += 1;
            }
            for _ in 0..s.learners {
                learners.push(next);
                here.push(next);
                next += 1;
            }
            ids.push(here);
        }
        assert!(!voters.is_empty(), "no site has a voter");
        let index = |n: &str| {
            cfg.sites
                .iter()
                .position(|s| s.name == n)
                .unwrap_or_else(|| panic!("WAN pair names unknown site {n}"))
        };
        let wan = cfg
            .wan
            .iter()
            .map(|(a, b, rtt)| {
                let (a, b) = (index(a), index(b));
                ((a.min(b), a.max(b)), *rtt)
            })
            .collect();
        Self {
            sites: cfg.sites.clone(),
            ids,
            voters,
            learners,
            wan,
        }
    }

    /// The sites.
    #[must_use]
    pub fn sites(&self) -> &[Site] {
        &self.sites
    }

    /// Site `site`'s engine node ids, voters first.
    #[must_use]
    pub fn engine_ids(&self, site: usize) -> &[NodeId] {
        self.ids.get(site).map_or(&[], Vec::as_slice)
    }

    /// Every unit's voters.
    #[must_use]
    pub fn voters(&self) -> &[NodeId] {
        &self.voters
    }

    /// Every unit's learners.
    #[must_use]
    pub fn learners(&self) -> &[NodeId] {
        &self.learners
    }

    /// Engine nodes in all.
    #[must_use]
    pub fn engine_nodes(&self) -> u64 {
        (self.voters.len() + self.learners.len()) as u64
    }

    /// Site `site`'s controller node.
    #[must_use]
    pub fn controller(&self, site: usize) -> Node {
        Node::new(format!("ctl-{}", self.sites[site].name))
    }

    /// The node of site `site`'s DC tier of etcd.
    #[must_use]
    pub fn tier_node(&self, site: usize) -> Node {
        Node::new(format!("etcd-{}", self.sites[site].name))
    }

    /// Every node of site `site`: its engine nodes, its controller and its
    /// tier. What a DC-wide fault hits.
    #[must_use]
    pub fn nodes(&self, site: usize) -> Vec<Node> {
        let mut v: Vec<Node> = self.engine_ids(site).iter().map(|id| name(*id)).collect();
        v.push(self.controller(site));
        v.push(self.tier_node(site));
        v
    }

    /// Every node but those of site `site`, the global tier's included.
    #[must_use]
    pub fn outside(&self, site: usize) -> Vec<Node> {
        let mut v: Vec<Node> = (0..self.sites.len())
            .filter(|s| *s != site)
            .flat_map(|s| self.nodes(s))
            .collect();
        v.push(Node::from(ETCD_NODE));
        v
    }

    /// The site node `n` belongs to (`None`: the global tier).
    #[must_use]
    pub fn site_of(&self, n: &Node) -> Option<usize> {
        (0..self.sites.len()).find(|s| self.nodes(*s).contains(n))
    }

    /// The round trip between sites `a` and `b` (zero within a site).
    #[must_use]
    pub fn rtt(&self, a: usize, b: usize) -> Duration {
        self.wan
            .get(&(a.min(b), a.max(b)))
            .copied()
            .unwrap_or_default()
    }

    /// The round trip from site `site` to the global tier: to its nearest
    /// other site (a quorum spread over the sites).
    #[must_use]
    pub fn global_rtt(&self, site: usize) -> Duration {
        (0..self.sites.len())
            .filter(|o| *o != site)
            .map(|o| self.rtt(site, o))
            .min()
            .unwrap_or_default()
    }

    /// `base` with this topology's nodes, voters and learners.
    #[must_use]
    pub fn repl_config(&self, base: &ReplSimConfig) -> ReplSimConfig {
        let mut c = base.clone();
        c.nodes = self.engine_nodes();
        c.raft.static_voters.clone_from(&self.voters);
        c.learners.clone_from(&self.learners);
        c
    }

    /// Sets the WAN links on `net` (see the module docs).
    pub fn set_links(&self, net: &SimNet, jitter: Duration) {
        let link = |rtt: Duration| LinkFault {
            latency: rtt / 2,
            jitter,
            loss: 0.0,
        };
        for a in 0..self.sites.len() {
            for b in (a + 1)..self.sites.len() {
                let rtt = self.rtt(a, b);
                if rtt.is_zero() {
                    continue;
                }
                for x in self.nodes(a) {
                    for y in self.nodes(b) {
                        net.set_link(&x, &y, link(rtt));
                    }
                }
            }
            let g = self.global_rtt(a);
            if !g.is_zero() {
                for x in self.nodes(a) {
                    net.set_link(&x, &Node::from(ETCD_NODE), link(g));
                }
            }
        }
    }

    /// A random plan of `cfg.faults` faults over `cfg.repl.workload` (see
    /// the module docs): DC cuts both ways and one way, whole-DC freezes
    /// (when `cfg.freezes`), whole-DC kills, single-node kills, pauses and
    /// clock skews, degraded WAN links.
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &DcSimConfig) -> FaultPlan {
        let topo = Self::new(cfg);
        let horizon = u64::try_from(cfg.repl.workload.as_millis())
            .unwrap_or(u64::MAX)
            .saturating_sub(1000)
            .max(1);
        let sites = topo.sites.len();
        let mut faults = Vec::new();
        for _ in 0..cfg.faults {
            let at_ms = rng.below(horizon);
            let site = rng.index(sites);
            let here = topo.nodes(site);
            let engines: Vec<Node> = topo.engine_ids(site).iter().map(|i| name(*i)).collect();
            let mut push = |fault| faults.push(PlannedFault { at_ms, fault });
            match rng.below(10) {
                // A DC cut off from everything else, and back.
                0 | 1 => push(FaultKind::Partition {
                    a: here,
                    b: topo.outside(site),
                    for_ms: rng.range(500..8000),
                }),
                // One way only: the DC hears nothing, or nobody hears it.
                2 => {
                    let (from, to) = if rng.chance(0.5) {
                        (here, topo.outside(site))
                    } else {
                        (topo.outside(site), here)
                    };
                    push(FaultKind::OneWay {
                        from,
                        to,
                        for_ms: rng.range(500..6000),
                    });
                }
                // The whole DC frozen, clocks stopped, then thawed.
                3 if cfg.freezes => {
                    let for_ms = rng.range(300..6000);
                    for node in here {
                        push(FaultKind::Freeze { node, for_ms });
                    }
                }
                // The DC's engine nodes all killed at once (they restart).
                4 if !engines.is_empty() => {
                    for node in engines {
                        push(FaultKind::Kill { node });
                    }
                }
                // A WAN link slower and lossy for a while.
                5 if sites > 1 => {
                    let other = (site + 1 + rng.index(sites - 1)) % sites;
                    let a = rng.pick(&topo.nodes(site)).clone();
                    let b = rng.pick(&topo.nodes(other)).clone();
                    push(FaultKind::Link {
                        a,
                        b,
                        latency_ms: rng.range(20..300),
                        jitter_ms: rng.range(0..50),
                        loss: if rng.chance(0.3) { 0.2 } else { 0.0 },
                        for_ms: rng.range(500..6000),
                    });
                }
                6 => {
                    let node = rng.pick(&topo.nodes(site)).clone();
                    // A tier's etcd never dies, only its DC's reach to it.
                    if node != topo.tier_node(site) {
                        push(FaultKind::Kill { node });
                    }
                }
                7 => push(FaultKind::Pause {
                    node: rng.pick(&topo.nodes(site)).clone(),
                    for_ms: rng.range(200..4000),
                }),
                _ => push(FaultKind::Skew {
                    node: rng.pick(&topo.nodes(site)).clone(),
                    offset_ms: i64::try_from(rng.range(0..2000)).unwrap_or(0) - 1000,
                    rate_ppm: i64::try_from(rng.range(0..1000)).unwrap_or(0) - 500,
                    for_ms: rng.range(500..6000),
                }),
            }
        }
        faults.sort_by_key(|f| f.at_ms);
        FaultPlan { faults }
    }
}

/// What a run did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DcRunStats {
    /// The engine workload's.
    pub repl: ReplRunStats,
    /// Controllers' permits sampled.
    pub lease_checks: u64,
    /// Of those, valid ones (each checked against the global tier).
    pub permits_valid: u64,
    /// Samples, right after a DC thawed, of a valid permit whose DC lease
    /// the global tier had already expired (the frozen-clock window).
    pub frozen_overruns: u64,
    /// The longest such stretch.
    pub max_frozen_overrun: Duration,
    /// Commits acknowledged with permits on, each checked against the
    /// global tier (SE2104).
    pub fence_acks: u64,
    /// Of those, acknowledged by a node of a DC whose lease the global tier
    /// no longer held, in the excused window of a node frozen with its DC.
    pub fence_residual_acks: u64,
    /// The longest time after its thaw such a node acknowledged a commit.
    pub fence_residual_max: Duration,
    /// Acknowledged commits that another DC's owner of the unit lacks: 0 by
    /// construction until a DC can take a unit over (SE2105).
    pub fence_conflicting_acks: u64,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The key each controller writes in its DC tier when it starts.
fn controller_key(dc: &DcId) -> sprig_meta::Key {
    Tier::Dc(dc.clone())
        .key("sim/controller")
        .unwrap_or_else(|e| panic!("{e}"))
}

/// A simulated installation of several data centres (see the module
/// docs).
pub struct DcSim {
    world: World,
    cfg: DcSimConfig,
    topo: DcTopology,
    tiers: Vec<SimEtcd>,
    /// Each site's controller's lease keeper, of its current incarnation.
    leases: Arc<Mutex<BTreeMap<usize, Arc<DcLease>>>>,
    repl: Arc<ReplCluster>,
    stats: Mutex<DcRunStats>,
    /// When each site's controller was frozen and thawed (true time since
    /// the run's plan started).
    freezes: Mutex<Vec<(usize, Duration, Duration)>>,
    /// The fence at the unit's acknowledgement check (with `fence`).
    acks: Arc<AckCheck>,
    /// Per site: when the current stretch of overrun samples began.
    overrun_since: Mutex<BTreeMap<usize, Duration>>,
    origin: Mutex<tokio::time::Instant>,
}

impl std::fmt::Debug for DcSim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DcSim")
            .field("sites", &self.topo.sites)
            .finish_non_exhaustive()
    }
}

impl DcSim {
    /// A fault plan for `cfg` ([`DcTopology::plan`]).
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &DcSimConfig) -> FaultPlan {
        DcTopology::plan(rng, cfg)
    }

    /// Lays out the sites on `world`'s network (WAN links, a DC tier per
    /// site, every DC's record in the global tier), and starts every
    /// controller and engine node.
    ///
    /// # Panics
    /// The configuration is invalid ([`DcTopology::new`]).
    pub async fn start(world: &World, cfg: DcSimConfig) -> Arc<Self> {
        let topo = DcTopology::new(&cfg);
        topo.set_links(world.net(), cfg.wan_jitter);
        let tiers = (0..topo.sites.len())
            .map(|s| {
                let n = topo.tier_node(s);
                SimEtcd::new(n.clone(), world.net().clone(), world.clock(&n))
            })
            .collect();
        // Every DC is active, as bootstrap leaves a DC that joined.
        let global = world.etcd().store();
        for (i, s) in topo.sites.iter().enumerate() {
            let rec = Record::new(DcRecord {
                dc_id: s.dc_id(),
                kind: if topo.engine_ids(i).is_empty() {
                    "witness".into()
                } else {
                    "full".into()
                },
                state: "active".into(),
                dc_epoch: 0,
                tags: serde_json::Map::new(),
                global_voter: true,
            });
            let put = Txn {
                when: Vec::new(),
                then: vec![Op::Put {
                    key: dc_key(&s.dc_id()).unwrap_or_else(|e| panic!("{e}")),
                    value: rec.encode().unwrap_or_else(|e| panic!("{e}")),
                    lease: None,
                }],
                otherwise: Vec::new(),
            };
            if let Err(e) = global.txn(put).await {
                world.fail(format!("dc sim: dcs/{} not written: {e}", s.dc()));
            }
        }
        let leases: Arc<Mutex<BTreeMap<usize, Arc<DcLease>>>> = Arc::default();
        let acks = Arc::new(AckCheck {
            world: world.clone(),
            topo: topo.clone(),
            half_ttl: cfg.lease.ttl / 2,
            excuse: !cfg.repl.counting_clock,
            freezes: Mutex::new(Vec::new()),
            origin: Mutex::new(tokio::time::Instant::now()),
            stats: Mutex::new(DcRunStats::default()),
        });
        let mut repl_cfg = topo.repl_config(&cfg.repl);
        if cfg.fence {
            repl_cfg.permits = Some(permit_hook(world, &topo, &leases, &acks));
        }
        let repl = ReplCluster::start(world, repl_cfg);
        let me = Arc::new(Self {
            world: world.clone(),
            cfg,
            topo,
            tiers,
            leases,
            acks,
            repl,
            stats: Mutex::new(DcRunStats::default()),
            freezes: Mutex::new(Vec::new()),
            overrun_since: Mutex::new(BTreeMap::new()),
            origin: Mutex::new(tokio::time::Instant::now()),
        });
        for s in 0..me.topo.sites.len() {
            me.spawn_controller(s);
        }
        me
    }

    fn spawn_controller(&self, site: usize) {
        let node = self.topo.controller(site);
        let dc = self.topo.sites[site].dc_id();
        let (leases, opts, tier) = (
            Arc::clone(&self.leases),
            self.cfg.lease,
            self.tiers[site].clone(),
        );
        self.world.spawn_node(&node, move |ctx| {
            let (leases, dc, tier) = (Arc::clone(&leases), dc.clone(), tier.clone());
            async move {
                let clock: Arc<dyn Clock> = ctx.clock();
                let lease = Arc::new(DcLease::new(
                    dc.clone(),
                    format!("{}#{}", ctx.node, ctx.incarnation),
                    ctx.meta(Tier::Global),
                    clock,
                    opts,
                ));
                lock(&leases).insert(site, Arc::clone(&lease));
                // Its record in its own DC's tier, written until it lands.
                let store = tier.client(&ctx.node, Tier::Dc(dc.clone()));
                let register = async {
                    let value = ctx.incarnation.to_be_bytes().to_vec();
                    loop {
                        let put = Txn {
                            when: Vec::new(),
                            then: vec![Op::Put {
                                key: controller_key(&dc),
                                value: value.clone(),
                                lease: None,
                            }],
                            otherwise: Vec::new(),
                        };
                        if store.txn(put).await.is_ok() {
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                };
                tokio::join!(lease.run(|| true), register);
            }
        });
    }

    /// The world.
    #[must_use]
    pub fn world(&self) -> &World {
        &self.world
    }

    /// The topology.
    #[must_use]
    pub fn topology(&self) -> &DcTopology {
        &self.topo
    }

    /// The engine nodes and their workload.
    #[must_use]
    pub fn repl(&self) -> &Arc<ReplCluster> {
        &self.repl
    }

    /// Site `site`'s DC tier.
    #[must_use]
    pub fn tier(&self, site: usize) -> &SimEtcd {
        &self.tiers[site]
    }

    /// The global tier.
    #[must_use]
    pub fn global(&self) -> &SimEtcd {
        self.world.etcd()
    }

    /// Site `site`'s controller's DC lease keeper (its current
    /// incarnation's), once it has started.
    #[must_use]
    pub fn lease(&self, site: usize) -> Option<Arc<DcLease>> {
        lock(&self.leases).get(&site).cloned()
    }

    /// Runs `plan` and the engine workload, sampling every controller's
    /// permit meanwhile.
    pub async fn run(self: &Arc<Self>, plan: &FaultPlan) {
        *lock(&self.origin) = tokio::time::Instant::now();
        *lock(&self.acks.origin) = tokio::time::Instant::now();
        for pf in &plan.faults {
            if let FaultKind::Freeze { node, for_ms } = &pf.fault {
                lock(&self.acks.freezes).push((
                    node.clone(),
                    Duration::from_millis(pf.at_ms),
                    Duration::from_millis(pf.at_ms + for_ms),
                ));
            }
        }
        // When the controllers' clocks stand still: an overrun then, or
        // right after the thaw, is the frozen-clock window, not a fault of
        // the lease. A pause healed inside a freeze lets the controller run
        // on its stopped clock until the freeze ends (seed 7600060 of
        // dc_spread_voters and dc_learners), which counts too.
        for pf in &plan.faults {
            if let FaultKind::Freeze { node, for_ms } = &pf.fault
                && let Some(site) = self.topo.site_of(node)
                && *node == self.topo.controller(site)
            {
                lock(&self.freezes).push((
                    site,
                    Duration::from_millis(pf.at_ms),
                    Duration::from_millis(pf.at_ms + for_ms),
                ));
            }
        }
        let stop = Arc::new(AtomicBool::new(false));
        let watch = {
            let (me, stop) = (Arc::clone(self), Arc::clone(&stop));
            self.world.spawn("dc lease watch", async move {
                me.watch_leases(&stop).await;
            })
        };
        let w = Arc::clone(&self.repl);
        tokio::join!(self.world.run_plan(plan), w.run_workload());
        stop.store(true, Ordering::SeqCst);
        let _ = watch.await;
    }

    async fn watch_leases(&self, stop: &AtomicBool) {
        let rng = self.world.rng().fork();
        while !stop.load(Ordering::SeqCst) {
            tokio::time::sleep(rng.duration(Duration::from_millis(30), Duration::from_millis(120)))
                .await;
            for site in 0..self.topo.sites.len() {
                self.probe(site).await;
            }
        }
    }

    /// Whether site `site`'s controller's clock stood still recently
    /// enough that it may still show a lease the global tier expired: from
    /// the freeze until a TTL (and a second) after the thaw.
    fn thawed_recently(&self, site: usize, now: Duration) -> bool {
        let window = self.cfg.lease.ttl + Duration::from_secs(1);
        lock(&self.freezes)
            .iter()
            .any(|(s, from, to)| *s == site && *from <= now && now <= *to + window)
    }

    /// One sample of site `site`'s permit against the global tier.
    async fn probe(&self, site: usize) {
        let ctl = self.topo.controller(site);
        let quiet = |me: &Self| {
            lock(&me.overrun_since).remove(&site);
        };
        if self.world.net().state(&ctl) != NodeState::Running {
            quiet(self);
            return;
        }
        let Some(lease) = self.lease(site) else {
            return;
        };
        // What the controller would grant a holder now: confirmed by a
        // keep-alive sent after the request (SE2104), or its own view.
        let Some(p) = lease.grant().await else {
            quiet(self);
            return;
        };
        lock(&self.stats).lease_checks += 1;
        if p.fenced || p.valid_ms == 0 {
            quiet(self);
            return;
        }
        lock(&self.stats).permits_valid += 1;
        let dc = self.topo.sites[site].dc_id();
        let held = match lease_key(&dc) {
            Ok(k) => self
                .world
                .etcd()
                .store()
                .get(&k, Consistency::Serializable)
                .await
                .ok()
                .flatten()
                .and_then(|kv| Record::<DcLeaseRecord>::decode(&kv.value).ok())
                .is_some_and(|r| r.body.dc_epoch == p.dc_epoch),
            Err(_) => false,
        };
        if held {
            quiet(self);
            return;
        }
        let now = lock(&self.origin).elapsed();
        if self.thawed_recently(site, now) && !self.cfg.thaw_strict {
            let since = *lock(&self.overrun_since).entry(site).or_insert(now);
            let mut st = lock(&self.stats);
            st.frozen_overruns += 1;
            st.max_frozen_overrun = st.max_frozen_overrun.max(now.saturating_sub(since));
            drop(st);
            self.world.record(format!(
                "dc {dc}: thawed controller still grants a permit (epoch {}, {} ms) after its lease expired",
                p.dc_epoch, p.valid_ms
            ));
        } else {
            self.world.fail(format!(
                "dc {dc}: its controller grants a valid permit (epoch {}, {} ms) while the global tier holds no DC lease of that epoch",
                p.dc_epoch, p.valid_ms
            ));
        }
    }

    /// Heals everything, then checks: the engine invariants
    /// ([`ReplCluster::check`]), every DC back with its lease and valid
    /// permits, every DC tier holding its controller's record.
    ///
    /// # Errors
    /// An invariant broke.
    pub async fn check(self: &Arc<Self>) -> Result<DcRunStats, super::SimError> {
        let repl = self.repl.check().await?;
        for (site, s) in self.topo.sites.iter().enumerate() {
            let deadline = tokio::time::Instant::now() + 6 * self.cfg.lease.ttl;
            loop {
                let valid = self.lease(site).is_some_and(|l| {
                    let p = l.permit();
                    !p.fenced && p.valid_ms > 0
                });
                if valid {
                    break;
                }
                if tokio::time::Instant::now() > deadline {
                    return Err(format!(
                        "dc sim: {} didn't take its DC lease back after healing",
                        s.dc()
                    )
                    .into());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                let got = self.tiers[site]
                    .store()
                    .with_tier(Tier::Dc(s.dc_id()))
                    .get(&controller_key(&s.dc_id()), Consistency::Serializable)
                    .await
                    .ok()
                    .flatten();
                if got.is_some() {
                    break;
                }
                if tokio::time::Instant::now() > deadline {
                    return Err(format!(
                        "dc sim: {}'s tier never got its controller's record",
                        s.dc()
                    )
                    .into());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        if let Some(f) = self.world.failures().first() {
            return Err(f.clone().into());
        }
        let mut st = *lock(&self.stats);
        st.repl = repl;
        let a = *lock(&self.acks.stats);
        st.fence_acks = a.fence_acks;
        st.fence_residual_acks = a.fence_residual_acks;
        st.fence_residual_max = a.fence_residual_max;
        st.fence_conflicting_acks = conflicting_acks();
        Ok(st)
    }
}

/// Acknowledged commits under the fence at the unit, checked against the
/// global tier as each is acknowledged (see the module docs).
struct AckCheck {
    world: World,
    topo: DcTopology,
    /// The longest permit a holder gets: `ttl/2`.
    half_ttl: Duration,
    /// Whether the residual window is excused: not with counting clocks,
    /// which show every node its own stop.
    excuse: bool,
    /// Every Freeze of the plan: the node, from, to (true time since the
    /// plan started).
    freezes: Mutex<Vec<(Node, Duration, Duration)>>,
    origin: Mutex<tokio::time::Instant>,
    stats: Mutex<DcRunStats>,
}

impl AckCheck {
    async fn ack(&self, id: NodeId) {
        let node = name(id);
        let Some(site) = self.topo.site_of(&node) else {
            return;
        };
        let dc = self.topo.sites[site].dc_id();
        lock(&self.stats).fence_acks += 1;
        let held = match lease_key(&dc) {
            Ok(k) => self
                .world
                .etcd()
                .store()
                .get(&k, Consistency::Serializable)
                .await
                .ok()
                .flatten()
                .is_some(),
            Err(_) => false,
        };
        if held {
            return;
        }
        let now = lock(&self.origin).elapsed();
        // The residual window: this node frozen with its DC, its clocks
        // stopped, up to `ttl/2` after the thaw (its permit's longest life
        // from a renewal sent before the freeze).
        let thawed = lock(&self.freezes)
            .iter()
            .filter(|(n, from, to)| *n == node && *from <= now && now <= *to + self.half_ttl)
            .map(|(_, _, to)| now.saturating_sub(*to))
            .min()
            .filter(|_| self.excuse);
        if let Some(after) = thawed {
            let mut st = lock(&self.stats);
            st.fence_residual_acks += 1;
            st.fence_residual_max = st.fence_residual_max.max(after);
            drop(st);
            self.world.record(format!(
                "dc {dc}: n{id} acknowledged a commit {after:?} after its thaw, its DC lease gone (the residual window)"
            ));
        } else {
            self.world.fail(format!(
                "dc {dc}: n{id} acknowledged a commit at {now:?} while the global tier held no DC lease of its DC"
            ));
        }
    }
}

/// Acknowledged commits that a DC which took a unit over lacks. No DC can
/// take a unit over until step 7 (SE2105: promotion of a standby into a
/// new incarnation, with a generation in Raft frames): 0 by construction.
/// Steps 6–7 count here every write acknowledged by the old home after the
/// new incarnation's commit point.
fn conflicting_acks() -> u64 {
    0
}

/// `Permits.Renew` from an engine node to its DC's controller over the
/// simulated network: the request's way there, the controller's grant
/// ([`DcLease::grant`]), the answer's way back.
struct SimPermitSource {
    world: World,
    from: Node,
    ctl: Node,
    site: usize,
    leases: Arc<Mutex<BTreeMap<usize, Arc<DcLease>>>>,
}

#[async_trait::async_trait]
impl PermitSource for SimPermitSource {
    async fn renew(&self, _req: &PermitRequest) -> sprig_common::Result<Permit> {
        let down = |what: &str| {
            sprig_common::SprigError::new(sprig_common::SprigCode::MetaUnavailable, what.to_owned())
        };
        let net = self.world.net();
        net.transit(&self.from, &self.ctl)
            .await
            .map_err(|_| down("no route to the controller"))?;
        net.wait_running(&self.ctl).await;
        let lease = lock(&self.leases)
            .get(&self.site)
            .cloned()
            .ok_or_else(|| down("no controller yet"))?;
        if !lease.settled() {
            return Err(down("the controller hasn't read the DC lease yet"));
        }
        let p = lease
            .grant()
            .await
            .ok_or_else(|| down("the controller can't confirm the DC lease"))?;
        net.transit(&self.ctl, &self.from)
            .await
            .map_err(|_| down("the answer was lost"))?;
        Ok(p)
    }
}

/// The repl harness's permit hook: each engine node renews from its site's
/// controller; each acknowledged commit goes to `acks`.
fn permit_hook(
    world: &World,
    topo: &DcTopology,
    leases: &Arc<Mutex<BTreeMap<usize, Arc<DcLease>>>>,
    acks: &Arc<AckCheck>,
) -> PermitHook {
    let (w, t, l) = (world.clone(), topo.clone(), Arc::clone(leases));
    let a = Arc::clone(acks);
    PermitHook {
        sources: Arc::new(move |id| {
            let site = t.site_of(&name(id)).unwrap_or(0);
            let src: Arc<dyn PermitSource> = Arc::new(SimPermitSource {
                world: w.clone(),
                from: name(id),
                ctl: t.controller(site),
                site,
                leases: Arc::clone(&l),
            });
            (t.sites()[site].dc(), vec![src])
        }),
        on_ack: Arc::new(move |id| {
            let a = Arc::clone(&a);
            Box::pin(async move { a.ack(id).await })
        }),
    }
}

/// One run: the workload under the plan, then the checks.
///
/// # Errors
/// An invariant broke.
pub async fn body(world: World, plan: FaultPlan, cfg: DcSimConfig) -> SimResult {
    let d = DcSim::start(&world, cfg).await;
    d.run(&plan).await;
    let s = d.check().await?;
    world.record(format!("stats {s:?}"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::faults::Faults;

    #[test]
    fn sites_number_their_nodes_in_order() {
        let t = DcTopology::new(&DcSimConfig::default());
        assert_eq!(t.voters(), &[1, 2, 3]);
        assert_eq!(t.learners(), &[4, 5]);
        assert_eq!(t.engine_ids(1), &[4, 5]);
        assert!(t.engine_ids(2).is_empty());
        assert_eq!(t.site_of(&Node::from("n5")), Some(1));
        assert_eq!(t.site_of(&Node::from("ctl-w")), Some(2));
        assert_eq!(t.site_of(&Node::from("etcd-a")), Some(0));
        assert_eq!(t.site_of(&Node::from(ETCD_NODE)), None);
        assert_eq!(t.rtt(1, 0), Duration::from_millis(30));
        assert_eq!(t.global_rtt(2), Duration::from_millis(60));
        let c = t.repl_config(&ReplSimConfig::default());
        assert_eq!((c.nodes, c.learners.clone()), (5, vec![4, 5]));
        assert_eq!(c.raft.static_voters, vec![1, 2, 3]);
        assert_eq!(Site::new("w", 0, 0).dc_id().as_str(), "dc-w");
    }

    #[test]
    fn plans_are_seeded_and_hit_whole_sites() {
        let cfg = DcSimConfig {
            faults: 40,
            ..DcSimConfig::default()
        };
        let p1 = DcSim::plan(&SimRng::new(4), &cfg);
        assert_eq!(p1, DcSim::plan(&SimRng::new(4), &cfg));
        assert!(p1.faults.windows(2).all(|w| w[0].at_ms <= w[1].at_ms));
        let t = DcTopology::new(&cfg);
        // Some fault cuts a whole site from the rest, global tier included.
        assert!(p1.faults.iter().any(|f| matches!(&f.fault,
            FaultKind::Partition { a, b, .. }
                if (0..3).any(|s| *a == t.nodes(s)) && b.contains(&Node::from(ETCD_NODE)))));
        let text = toml::to_string(&p1).unwrap();
        assert_eq!(toml::from_str::<FaultPlan>(&text).unwrap(), p1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cut_dc_loses_its_tier_and_the_global_one() {
        let world = World::new(3);
        let t = DcTopology::new(&DcSimConfig::default());
        t.set_links(world.net(), Duration::ZERO);
        let tier_a = SimEtcd::new(
            t.tier_node(0),
            world.net().clone(),
            world.clock(&t.tier_node(0)),
        );
        let a = Tier::Dc(Site::new("a", 0, 0).dc_id());
        let key = a.key("x").unwrap();
        let gkey = Tier::Global.key("x").unwrap();
        let get = |c: Arc<dyn MetaStore>, k: sprig_meta::Key| async move {
            c.get(&k, Consistency::Linearizable).await.is_ok()
        };
        let (in_a, in_b) = (name(1), name(4));
        // One WAN round trip from b to a's tier.
        let t0 = tokio::time::Instant::now();
        assert!(get(tier_a.client(&in_b, a.clone()), key.clone()).await);
        let rtt = t0.elapsed();
        assert!(
            rtt >= Duration::from_millis(30) && rtt < Duration::from_millis(40),
            "{rtt:?}"
        );
        let f = world.faults().clone();
        let cut = f.partition(&t.nodes(0), &t.outside(0)).await.unwrap();
        assert!(get(tier_a.client(&in_a, a.clone()), key.clone()).await);
        assert!(!get(tier_a.client(&in_b, a.clone()), key.clone()).await);
        assert!(!get(world.etcd().client(&in_a, Tier::Global), gkey.clone()).await);
        assert!(get(world.etcd().client(&in_b, Tier::Global), gkey.clone()).await);
        f.heal(cut).await.unwrap();
        assert!(get(world.etcd().client(&in_a, Tier::Global), gkey).await);
    }
}
