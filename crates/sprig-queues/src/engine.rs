//! The queue engine of one gateway: [`QueueEngine`] implements
//! `sprig-proto-amqp`'s [`QueueBackend`].
//!
//! What it stands on is behind three traits the gateway implements over
//! the node's engine and etcd (and tests over memory):
//!
//! - [`MqCatalog`]: vhosts, the durable model (catalog snapshots), message
//!   stores, privileges, settings and the tenant's token key;
//! - [`Leases`]: one owner per queue (an etcd lease);
//! - [`TempRegistry`]: temporary queues of other gateways.
//!
//! **Owner slots.** Every queue the gateway uses has a slot: a command
//! channel created at once (so `basic.publish`, which must not wait,
//! keeps per-channel order) and a task that finds the queue's owner and
//! then serves the channel:
//!
//! - the lease holder, if any (etcd);
//! - else the gateway a move chose, if it is live;
//! - else the rendezvous choice among the tenant's home-DC gateways
//!   ([`crate::relay::Placement`]).
//!
//! If that is this gateway, it takes the lease and runs the owner; else
//! the slot relays to the owner over the peer service
//! ([`crate::relay`]). When the owner moves, the slot looks again with the
//! commands that wait, so clients see no difference; 39260
//! (`OWNER_MOVED`) is left for an owner that can't be reached. Without a
//! peer transport (one gateway, tests) a queue held elsewhere is 39260.
//!
//! **The forwarder** of each vhost store moves its outbox: dead letters,
//! due delayed messages and transactional publishes, enqueued with the
//! outbox row's id as the message id, so a replay after a crash is a
//! no-op (`uk_msg`). One gateway forwards a store at a time (a lease),
//! per outbox part: a split queues object's shards each have one, held
//! where that shard's unit is led (SE1657).

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use sprig_common::CancellationToken;
use sprig_proto_amqp::auth::Principal;
use sprig_proto_amqp::backend::{ConnKey, ConsumerId, EventSender, QueueBackend, Vhost};
use sprig_proto_amqp::error::{MqCode, MqError};
use sprig_proto_amqp::mem::Perm;
use sprig_proto_amqp::message::Delivery;
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::memstore::MemStore;
use crate::msg;
use crate::owner::{
    self, Clock, Cmd, ConsumerSpec, DeliverySink, Exit, Holder, Incoming, OwnerEvent, OwnerHandle,
    OwnerParams, SlotKind,
};
use crate::relay::{PeerTransport, Placement, QueueRef, RemoteEnd};
use crate::settings::QueueSettings;
use crate::store::{MsgStore, OutDest, OutKind, OutboxRow};
use crate::token::TokenKey;
use crate::topology::{BindingDef, ExchangeDef, QueueCfg, QueueDef, TempSet, Topology, View};

/// A virtual host as the engine knows it: a logical database of a
/// tenant.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VhostRef {
    /// The tenant.
    pub tenant: u64,
    /// The database.
    pub db_id: u32,
    /// Its name.
    pub db: String,
    /// The vhost name the client used.
    pub name: String,
}

/// A change to the durable model, applied as one catalog change.
#[derive(Debug, Clone)]
pub enum TopoChange {
    /// `exchange.declare` (id 0: the catalog assigns one).
    AddExchange(ExchangeDef),
    /// `exchange.delete`, with its bindings.
    DelExchange(String),
    /// `queue.declare` (id 0: the catalog assigns one).
    AddQueue(QueueDef),
    /// `queue.delete`, with its bindings.
    DelQueue(String),
    /// `queue.bind`, `exchange.bind`.
    Bind(BindingDef),
    /// `queue.unbind`, `exchange.unbind`.
    Unbind(BindingDef),
}

/// The catalog side of the engine.
#[async_trait]
pub trait MqCatalog: Send + Sync + 'static {
    /// Maps a vhost to a database of the principal's tenant, checking it
    /// may be used (39250, 39253).
    async fn open(&self, p: &Principal, vhost: &str) -> Result<VhostRef, MqError>;

    /// The durable model as last read (never waits).
    fn topology(&self, v: &VhostRef) -> Arc<Topology>;

    /// The durable model, reloaded if the catalog moved.
    async fn refresh(&self, v: &VhostRef) -> Result<Arc<Topology>, MqError>;

    /// Applies a change in one versioned catalog change; returns the model
    /// after it.
    async fn change(&self, v: &VhostRef, c: TopoChange) -> Result<Arc<Topology>, MqError>;

    /// The message store of the vhost (its database's default shard).
    async fn store(&self, v: &VhostRef) -> Result<Arc<dyn MsgStore>, MqError>;

    /// The tenant's delivery-token key.
    fn token_key(&self, tenant: u64) -> Option<Arc<TokenKey>>;

    /// Whether `p` may do `perm` on the object `name` (`kind` is
    /// `exchange` or `queue`).
    fn allowed(&self, p: &Principal, v: &VhostRef, perm: Perm, kind: &str, name: &str) -> bool;

    /// Settings for the vhost.
    fn settings(&self, v: &VhostRef) -> QueueSettings;

    /// Whether the feed-driven forwarder that serves the vhost's tenant
    /// runs now (its cluster's `queue-forwarder-beats/` beat is fresh). The
    /// fallback then leaves transactional publishes to
    /// it for [`FALLBACK_WHILE_FEED_RUNS_MS`]. `false` (the default) when
    /// unknown: the fallback takes them after `queue.forward_fallback_ms`.
    async fn feed_forwarder_runs(&self, _v: &VhostRef) -> bool {
        false
    }

    /// The engine closed the vhost on this gateway (it went unused for
    /// `queue.vhost_idle_close_seconds`): let go of what was kept for it,
    /// such as its store handle. The next use opens it again.
    async fn closed(&self, _v: &VhostRef) {}
}

/// With `queue.forwarder = feed`, while the feed-driven forwarder runs
/// ([`MqCatalog::feed_forwarder_runs`]), the polling fallback takes only
/// transactional publishes older than this. The fallback reads
/// rows in insert order, which isn't their commit order: before, it took
/// rows older than `queue.forward_fallback_ms` (2 s) whenever the feed was
/// slow to forward them (a tenant's first forwards, a loaded machine), and
/// some then reached the queue ahead of rows committed before them.
pub const FALLBACK_WHILE_FEED_RUNS_MS: u64 = 30_000;

/// How often a vhost's forwarder looks at its stores while there is work.
pub const POLL_MS: u64 = 200;

/// The longest a vhost's forwarder sleeps when its stores had nothing to
/// forward: `queue.forward_fallback_ms`'s default, so the
/// polling fallback is no later than it was.
pub const IDLE_POLL_MAX_MS: u64 = 2_000;

/// What [`Leases::acquire`] found.
#[derive(Debug, Clone)]
pub enum Acquired {
    /// This gateway owns it until the token is cancelled.
    Mine(CancellationToken),
    /// Another gateway holds it.
    Held(String),
}

/// Owner leases (`/sprig/dc/<dc>/queue-owners/<tenant>/<object>`).
#[async_trait]
pub trait Leases: Send + Sync + 'static {
    /// This gateway's id.
    fn me(&self) -> &str;
    /// Takes the lease of `object` if free.
    async fn acquire(&self, tenant: u64, object: u64) -> Result<Acquired, MqError>;
    /// Gives it back.
    async fn release(&self, tenant: u64, object: u64);
    /// Who holds the lease of `object` now, if anyone.
    async fn holder(&self, tenant: u64, object: u64) -> Result<Option<String>, MqError>;
    /// Whether this gateway may take the lease of `tenant`'s queue
    /// `object` from another holder before its time runs out: only it can
    /// commit the queue's writes now (it leads the queue's replicated
    /// unit: the tenant's, or its queue slot's shard unit, SE1653), so a
    /// holder elsewhere is dead or fenced. Default: never.
    fn may_take_over(&self, tenant: u64, object: u64) -> bool {
        let _ = (tenant, object);
        false
    }
    /// Whether this gateway may hold the lease of `object` now: not while
    /// another node is known to lead the unit whose writes it makes (a
    /// forwarder part's, SE1657: its deletes commit only there). Default:
    /// always.
    fn may_hold(&self, tenant: u64, object: u64) -> bool {
        let _ = (tenant, object);
        true
    }
}

/// Temporary queues of other gateways (and publishing this gateway's).
#[async_trait]
pub trait TempRegistry: Send + Sync + 'static {
    /// Publishes this gateway's temporary queues of a vhost (a declare
    /// answers after it, so other gateways can route to the queue).
    async fn publish(&self, v: &VhostRef, set: &TempSet);
    /// Other gateways' temporary queues of a vhost.
    fn others(&self, v: &VhostRef) -> Option<Arc<TempSet>>;
}

/// Told when a queue's owner on this gateway finds the queue went from
/// empty to holding ready messages, or back, and once when the owner
/// starts: the ready index of fan-in consumers.
/// Must not block.
pub trait ReadyHook: Send + Sync + 'static {
    /// Queue `queue` (`id`) of vhost `v` has ready messages, or none.
    fn ready(&self, v: &VhostRef, queue: &str, id: u64, ready: bool);
}

/// No other gateways.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoTemps;

#[async_trait]
impl TempRegistry for NoTemps {
    async fn publish(&self, _v: &VhostRef, _set: &TempSet) {}
    fn others(&self, _v: &VhostRef) -> Option<Arc<TempSet>> {
        None
    }
}

/// What the engine is built from.
#[derive(Clone)]
pub struct EngineDeps {
    /// Catalog, stores, privileges.
    pub catalog: Arc<dyn MqCatalog>,
    /// Owner leases.
    pub leases: Arc<dyn Leases>,
    /// Other gateways' temporary queues.
    pub temps: Arc<dyn TempRegistry>,
    /// Time.
    pub clock: Arc<dyn Clock>,
    /// This gateway's slot (temporary queue ids).
    pub slot: u32,
    /// The relay to other gateways' owners (`None`: one gateway).
    pub peers: Option<Arc<dyn PeerTransport>>,
    /// Owner placement (`None`: the first gateway that needs a queue owns
    /// it).
    pub placement: Option<Arc<dyn Placement>>,
}

impl std::fmt::Debug for EngineDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineDeps")
            .field("slot", &self.slot)
            .finish_non_exhaustive()
    }
}

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A consumer as the engine tracks it (re-attachment after an owner
/// move).
pub(crate) struct ConsumerRec {
    pub(crate) conn: ConnKey,
    pub(crate) queue: String,
    pub(crate) queue_id: AtomicU64,
    pub(crate) no_ack: bool,
    pub(crate) exclusive: bool,
    pub(crate) priority: i32,
    pub(crate) credit_out: AtomicU32,
    /// Deliveries not settled yet (reported on re-attachment).
    pub(crate) held: Mutex<std::collections::BTreeSet<sprig_proto_amqp::message::DeliveryId>>,
}

/// One vhost on this gateway: shared by its connections.
pub(crate) struct VShared {
    pub(crate) r: VhostRef,
    pub(crate) engine: Weak<Inner>,
    /// This gateway's temporary queues.
    pub(crate) temp: Mutex<TempSet>,
    /// Their messages.
    pub(crate) mem: Arc<MemStore>,
    pub(crate) conns: Mutex<HashMap<ConnKey, EventSender>>,
    pub(crate) consumers: Mutex<HashMap<ConsumerId, Arc<ConsumerRec>>>,
    pub(crate) owners: Mutex<HashMap<u64, OwnerHandle>>,
    pub(crate) events: mpsc::UnboundedSender<OwnerEvent>,
    pub(crate) wake: Arc<Notify>,
    pub(crate) blocked: std::sync::atomic::AtomicBool,
    pub(crate) quota: Mutex<(i64, u64)>,
    pub(crate) stop: CancellationToken,
    /// When it was last used, by the engine's clock: opened by a
    /// connection, a SQL statement or a relay stream, a connection closed,
    /// rows forwarded. An idle vhost closes ([`crate::idle`]).
    pub(crate) last_used: AtomicI64,
}

impl VShared {
    /// The routing view: durable and temporary queues.
    pub(crate) fn with_view<T>(&self, f: impl FnOnce(View<'_>) -> T) -> Option<T> {
        let e = self.engine.upgrade()?;
        let topo = e.deps.catalog.topology(&self.r);
        let mine = lock(&self.temp);
        let merged;
        let temp = match e.deps.temps.others(&self.r) {
            Some(o) if !o.queues.is_empty() => {
                let mut m = (*o).clone();
                m.queues
                    .extend(mine.queues.iter().map(|(k, v)| (k.clone(), Arc::clone(v))));
                m.bindings.extend(mine.bindings.iter().cloned());
                merged = m;
                &merged
            }
            _ => &*mine,
        };
        Some(f(View { topo: &topo, temp }))
    }

    pub(crate) fn queue(&self, name: &str) -> Option<Arc<QueueDef>> {
        self.with_view(|v| v.queue(name).cloned()).flatten()
    }

    pub(crate) fn queue_by_id(&self, id: u64) -> Option<Arc<QueueDef>> {
        if let Some(q) = lock(&self.temp).queues.values().find(|q| q.id == id) {
            return Some(Arc::clone(q));
        }
        let e = self.engine.upgrade()?;
        if let Some(o) = e.deps.temps.others(&self.r)
            && let Some(q) = o.queues.values().find(|q| q.id == id)
        {
            return Some(Arc::clone(q));
        }
        e.deps
            .catalog
            .topology(&self.r)
            .queues
            .values()
            .find(|q| q.id == id)
            .cloned()
    }

    pub(crate) fn settings(&self) -> QueueSettings {
        self.engine
            .upgrade()
            .map(|e| e.deps.catalog.settings(&self.r))
            .unwrap_or_default()
    }

    /// The owner slot of `q`, created (and its owner found) if needed.
    pub(crate) fn slot(self: &Arc<Self>, q: &Arc<QueueDef>) -> OwnerHandle {
        self.slot_mode(q, false)
    }

    fn slot_mode(self: &Arc<Self>, q: &Arc<QueueDef>, serve: bool) -> OwnerHandle {
        let mut owners = lock(&self.owners);
        if let Some(h) = owners.get(&q.id)
            && h.alive()
        {
            return h.clone();
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let (ktx, krx) = watch::channel(SlotKind::Resolving);
        let h = OwnerHandle {
            queue: q.id,
            tx,
            epoch: 0,
            kind: krx,
        };
        owners.insert(q.id, h.clone());
        drop(owners);
        tokio::spawn(Arc::clone(self).run_slot(Arc::clone(q), rx, ktx, serve));
        h
    }

    /// The running slot of a queue id, if any.
    pub(crate) fn slot_of(&self, id: u64) -> Option<OwnerHandle> {
        lock(&self.owners).get(&id).filter(|h| h.alive()).cloned()
    }

    /// The slot a relay stream from another gateway feeds: the owner must
    /// run here. Waits while the slot is still finding its owner; a slot
    /// that relays elsewhere is 39260 (the opener looks again).
    pub(crate) async fn serve_slot(
        self: &Arc<Self>,
        q: &Arc<QueueDef>,
    ) -> Result<(OwnerHandle, CancellationToken), MqError> {
        let h = self.slot_mode(q, true);
        let mut k = h.kind.clone();
        let wait = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let cur = k.borrow_and_update().clone();
                match cur {
                    SlotKind::Resolving => {
                        if k.changed().await.is_err() {
                            return SlotKind::Gone;
                        }
                    }
                    other => return other,
                }
            }
        })
        .await;
        match wait {
            Ok(SlotKind::Local(done)) => Ok((h, done)),
            Ok(SlotKind::Remote(g)) => Err(MqError::new(
                MqCode::OwnerMoved,
                format!("queue '{}' is owned by gateway {g}", q.name),
            )),
            Ok(_) | Err(_) => Err(MqError::new(
                MqCode::OwnerMoved,
                format!("queue '{}' has no owner here", q.name),
            )),
        }
    }

    fn owner_params(&self, e: &Inner, q: &Arc<QueueDef>, no_move_before_ms: i64) -> OwnerParams {
        let s = e.deps.catalog.settings(&self.r);
        let topo = e.deps.catalog.topology(&self.r);
        let cfg = QueueCfg::of(q, &topo.policies, s.delivery_limit_default);
        OwnerParams {
            tenant: self.r.tenant,
            db: self.r.db_id,
            queue: Arc::clone(q),
            cfg,
            batch_rows: s.batch_rows,
            cache_bytes: s.cache_bytes,
            page: 1000,
            consumer_timeout_ms: s.consumer_timeout_ms,
            max_unacked: s.max_unacked,
            hold_check_ms: 5_000,
            tokens: e.deps.catalog.token_key(self.r.tenant),
            clock: Arc::clone(&e.deps.clock),
            events: self.events.clone(),
            grace_ms: i64::try_from(s.takeover_grace_ms).unwrap_or(2000),
            move_after_ms: if e.deps.placement.is_some() && e.deps.peers.is_some() {
                i64::try_from(s.owner_move_after_ms).unwrap_or(0)
            } else {
                0
            },
            no_move_before_ms,
        }
    }

    fn queue_ref(&self, e: &Inner, q: &QueueDef) -> QueueRef {
        QueueRef {
            tenant: self.r.tenant,
            db_id: self.r.db_id,
            db: self.r.db.clone(),
            vhost: self.r.name.clone(),
            queue_id: q.id,
            queue: q.name.clone(),
            from: e.deps.leases.me().to_owned(),
        }
    }

    /// The gateway a queue's owner should be on when no one holds its
    /// lease: a live move target, else the rendezvous choice. `None`
    /// without placement or candidates.
    async fn choose(&self, e: &Inner, object: u64) -> (Option<String>, i64) {
        let Some(pl) = &e.deps.placement else {
            return (None, 0);
        };
        let cands = pl.candidates(self.r.tenant, object).await;
        if cands.is_empty() {
            return (None, 0);
        }
        let cooldown = i64::try_from(self.settings().owner_move_cooldown_ms).unwrap_or(0);
        if let Some((g, at)) = pl.preferred(self.r.tenant, object).await
            && cands.contains(&g)
        {
            return (Some(g), at.saturating_add(cooldown));
        }
        (
            crate::relay::rendezvous(&cands, self.r.tenant, object).cloned(),
            0,
        )
    }

    /// Whether this gateway may own queue `object` (it is one of the
    /// placement's candidates, or there is no placement).
    async fn may_own_here(&self, e: &Inner, object: u64) -> bool {
        match &e.deps.placement {
            None => true,
            Some(pl) => {
                let c = pl.candidates(self.r.tenant, object).await;
                c.is_empty() || c.iter().any(|g| g == e.deps.leases.me())
            }
        }
    }

    /// Takes the lease here: the owner runs here, or (`Held`) relays to
    /// the holder.
    async fn take_lease(&self, e: &Inner, q: &QueueDef, serve: bool) -> Result<Plan, MqError> {
        match e.deps.leases.acquire(self.r.tenant, q.id).await? {
            Acquired::Mine(lost) => match e.deps.catalog.store(&self.r).await {
                Ok(store) => Ok(Plan::Local { lost, store }),
                Err(err) => {
                    e.deps.leases.release(self.r.tenant, q.id).await;
                    Err(err)
                }
            },
            Acquired::Held(g) if e.deps.peers.is_none() => Err(MqError::new(
                MqCode::OwnerMoved,
                format!(
                    "queue '{}' is served by gateway {g}; connect there (no queue relay between gateways on this one)",
                    q.name
                ),
            )),
            Acquired::Held(g) if serve => Err(MqError::new(
                MqCode::OwnerMoved,
                format!("queue '{}' is owned by gateway {g}", q.name),
            )),
            Acquired::Held(g) => Ok(Plan::Remote(g)),
        }
    }

    /// Where a slot's owner is.
    async fn resolve(&self, e: &Inner, q: &QueueDef, serve: bool) -> Result<Plan, MqError> {
        let me = e.deps.leases.me();
        if let Some(g) = &q.temp_on {
            return if g == me {
                Ok(Plan::Temp)
            } else if serve || e.deps.peers.is_none() {
                Err(MqError::new(
                    MqCode::OwnerMoved,
                    format!("queue '{}' lives on gateway {g}", q.name),
                ))
            } else {
                Ok(Plan::Remote(g.clone()))
            };
        }
        if serve || e.deps.peers.is_none() {
            return self.take_lease(e, q, serve).await;
        }
        match e.deps.leases.holder(self.r.tenant, q.id).await? {
            Some(g) if g == me => self.take_lease(e, q, false).await,
            Some(g) => Ok(Plan::Remote(g)),
            None => match self.choose(e, q.id).await {
                (Some(g), _) if g != me => Ok(Plan::Remote(g)),
                _ => self.take_lease(e, q, false).await,
            },
        }
    }

    /// A slot: finds the owner and serves the commands, here or over the
    /// relay, looking again when the owner moves.
    async fn run_slot(
        self: Arc<Self>,
        q: Arc<QueueDef>,
        mut rx: mpsc::UnboundedReceiver<Cmd>,
        kind: watch::Sender<SlotKind>,
        serve: bool,
    ) {
        let Some(e) = self.engine.upgrade() else {
            return;
        };
        let mut forced: Option<String> = None;
        let mut ready: Option<Plan> = None;
        let mut rounds = 0u32;
        let mut window = e.deps.clock.now_ms();
        loop {
            if self.stop.is_cancelled() {
                owner::fail_all(
                    &mut rx,
                    &MqError::new(MqCode::OwnerMoved, "the gateway is stopping"),
                );
                break;
            }
            // Damping: an owner that keeps moving is given up on for now.
            let now = e.deps.clock.now_ms();
            if now - window > 2_000 {
                window = now;
                rounds = 0;
            }
            rounds += 1;
            if rounds > 8 {
                owner::fail_all(
                    &mut rx,
                    &MqError::new(
                        MqCode::OwnerMoved,
                        format!("queue '{}': its owner keeps moving", q.name),
                    ),
                );
                break;
            }
            let plan = if let Some(p) = ready.take() {
                Ok(p)
            } else {
                match forced.take() {
                    Some(g) if g != e.deps.leases.me() => Ok(Plan::Remote(g)),
                    _ => self.resolve(&e, &q, serve).await,
                }
            };
            let plan = match plan {
                Ok(p) => p,
                Err(err) => {
                    owner::fail_all(&mut rx, &err);
                    break;
                }
            };
            match plan {
                Plan::Temp => {
                    let done = CancellationToken::new();
                    let _ = kind.send(SlotKind::Local(done.clone()));
                    let store: Arc<dyn MsgStore> = Arc::clone(&self.mem) as Arc<dyn MsgStore>;
                    let _ = owner::run_owned(self.owner_params(&e, &q, i64::MAX), store, rx).await;
                    done.cancel();
                    break;
                }
                Plan::Local { lost, store } => {
                    let done = CancellationToken::new();
                    let _ = kind.send(SlotKind::Local(done.clone()));
                    let (_, no_move_before) = if e.deps.placement.is_some() {
                        self.choose(&e, q.id).await
                    } else {
                        (None, 0)
                    };
                    // A lost lease stops the owner (its next write would
                    // be fenced anyway).
                    if let Some(h) = self.slot_of(q.id) {
                        let stop = self.stop.clone();
                        let done2 = done.clone();
                        tokio::spawn(async move {
                            tokio::select! {
                                () = lost.cancelled() => { let _ = h.send(Cmd::Stop); }
                                () = stop.cancelled() => { let _ = h.send(Cmd::Stop); }
                                () = done2.cancelled() => {}
                                () = h.tx.closed() => {}
                            }
                        });
                    }
                    let exit =
                        owner::run_owned(self.owner_params(&e, &q, no_move_before), store, rx)
                            .await;
                    done.cancel();
                    e.deps.leases.release(self.r.tenant, q.id).await;
                    match exit {
                        Exit::Stopped => break,
                        Exit::HandedOff { to, rx: back } => {
                            tracing::info!(queue = %q.name, to = %to, "queue owner handed off");
                            rx = back;
                            forced = Some(to);
                        }
                    }
                }
                Plan::Remote(g) => {
                    let _ = kind.send(SlotKind::Remote(g.clone()));
                    let Some(peers) = e.deps.peers.clone() else {
                        owner::fail_all(
                            &mut rx,
                            &MqError::new(MqCode::OwnerMoved, "no queue relay"),
                        );
                        break;
                    };
                    let link = match peers.open(&g, self.queue_ref(&e, &q)).await {
                        Ok(l) => l,
                        Err(err) => {
                            // A chosen owner that can't be reached: if no
                            // one holds the lease (or only this gateway can
                            // commit the queue's writes, so the holder is
                            // gone), own the queue here.
                            if q.temp_on.is_none()
                                && self.may_own_here(&e, q.id).await
                                && (e.deps.leases.may_take_over(self.r.tenant, q.id)
                                    || matches!(
                                        e.deps.leases.holder(self.r.tenant, q.id).await,
                                        Ok(None)
                                    ))
                                && let Ok(p @ Plan::Local { .. }) =
                                    self.take_lease(&e, &q, true).await
                            {
                                ready = Some(p);
                                continue;
                            }
                            tracing::debug!(queue = %q.name, gateway = %g, error = %err, "queue owner unreachable");
                            owner::fail_all(&mut rx, &err);
                            break;
                        }
                    };
                    match crate::relay::remote(link, &mut rx).await {
                        RemoteEnd::Stopped => break,
                        RemoteEnd::Lost(err) => {
                            tracing::debug!(queue = %q.name, gateway = %g, error = %err, "queue relay ended; looking for the owner again");
                            let _ = kind.send(SlotKind::Resolving);
                            tokio::time::sleep(Duration::from_millis(30)).await;
                        }
                    }
                }
            }
        }
        let _ = kind.send(SlotKind::Gone);
        let mut o = lock(&self.owners);
        if o.get(&q.id).is_some_and(|h| !h.alive()) {
            o.remove(&q.id);
        }
    }

    /// Re-attaches a consumer whose owner moved.
    pub(crate) fn reattach(self: &Arc<Self>, id: ConsumerId, rec: Arc<ConsumerRec>) {
        let v = Arc::clone(self);
        tokio::spawn(async move {
            for attempt in 0..50u64 {
                tokio::time::sleep(Duration::from_millis(100 + attempt * 50)).await;
                if !lock(&v.consumers).contains_key(&id) {
                    return;
                }
                let Some(q) = v.queue(&rec.queue) else {
                    v.consumer_gone(
                        id,
                        MqError::not_found(format!("queue '{}' was deleted", rec.queue)),
                    );
                    return;
                };
                let Some(sender) = lock(&v.conns).get(&rec.conn).cloned() else {
                    return;
                };
                rec.queue_id.store(q.id, Ordering::Relaxed);
                let h = v.slot(&q);
                let (tx, rx) = oneshot::channel();
                let spec = ConsumerSpec {
                    id,
                    holder: Holder {
                        origin: 0,
                        conn: rec.conn,
                    },
                    sink: Arc::new(LocalSink {
                        events: sender,
                        rec: Arc::clone(&rec),
                        vhost: Arc::downgrade(&v),
                    }),
                    no_ack: rec.no_ack,
                    exclusive: rec.exclusive,
                    priority: rec.priority,
                    held: lock(&rec.held).iter().copied().collect(),
                    from: None,
                };
                if !h.send(Cmd::Attach(spec, tx)) {
                    continue;
                }
                match rx.await {
                    Ok(Ok(())) => {
                        let credit = rec.credit_out.load(Ordering::Relaxed);
                        let _ = h.send(Cmd::Credit {
                            consumer: id,
                            credit,
                            drain: false,
                        });
                        return;
                    }
                    Ok(Err(e)) if e.code != MqCode::OwnerMoved => {
                        v.consumer_gone(id, e);
                        return;
                    }
                    _ => {}
                }
            }
            v.consumer_gone(
                id,
                MqError::new(
                    MqCode::OwnerMoved,
                    format!("queue '{}' has no owner", rec.queue),
                ),
            );
        });
    }

    /// Ends a consumer on the engine's side and tells its connection.
    pub(crate) fn consumer_gone(&self, id: ConsumerId, reason: MqError) {
        let Some(rec) = lock(&self.consumers).remove(&id) else {
            return;
        };
        if let Some(tx) = lock(&self.conns).get(&rec.conn) {
            let _ = tx.send(sprig_proto_amqp::backend::Event::Cancelled {
                consumer: id,
                reason,
            });
        }
    }

    /// Deletes a queue on the engine's side (auto-delete, `x-expires`,
    /// exclusive queues of a closed connection).
    pub(crate) async fn drop_queue(self: &Arc<Self>, q: &Arc<QueueDef>) {
        let h = self.slot(q);
        let (tx, rx) = oneshot::channel();
        if h.send(Cmd::Delete {
            if_unused: false,
            if_empty: false,
            reply: tx,
        }) {
            let _ = rx.await;
        }
        lock(&self.owners).remove(&q.id);
        self.forget_queue(q).await;
    }

    /// Removes a queue from the model (temporary or durable).
    pub(crate) async fn forget_queue(&self, q: &QueueDef) {
        if q.temp_on.is_some() {
            let set = {
                let mut t = lock(&self.temp);
                t.queues.remove(&q.name);
                t.bindings.retain(|b| {
                    !(b.dest_kind == sprig_proto_amqp::backend::DestKind::Queue && b.dest == q.name)
                });
                t.clone()
            };
            if let Some(e) = self.engine.upgrade() {
                e.deps.temps.publish(&self.r, &set).await;
            }
        } else if let Some(e) = self.engine.upgrade()
            && let Err(err) = e
                .deps
                .catalog
                .change(&self.r, TopoChange::DelQueue(q.name.clone()))
                .await
        {
            tracing::warn!(queue = %q.name, error = %err, "queue delete not recorded in the catalog");
        }
    }

    /// Enqueues outbox rows (forwarder, `tx.commit`): waits for every
    /// destination's confirm. `Ok` when every row is done.
    pub(crate) async fn forward(self: &Arc<Self>, rows: &[OutboxRow]) -> Result<(), MqError> {
        let mut waits = Vec::new();
        // One command per queue with every row for it, in row order: the
        // owner checks the replays of a whole command in one lookup.
        let mut per_queue: Vec<(Arc<QueueDef>, Vec<(Incoming, Option<owner::Reply<()>>)>)> =
            Vec::new();
        for row in rows {
            let mut m = match msg::rebuild(
                row.fmt,
                row.exchange.clone(),
                row.routing_key.clone(),
                row.props.clone(),
                row.body.clone(),
            ) {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(error = %e, "unreadable outbox row dropped");
                    continue;
                }
            };
            let deaths = row.deaths.as_deref().and_then(msg::decode_deaths);
            if deaths.is_some() {
                m.info.ttl_ms = None;
            }
            let m = Arc::new(m);
            let targets: Vec<Arc<QueueDef>> = match &row.dest {
                OutDest::Queues(ids) => ids.iter().filter_map(|i| self.queue_by_id(*i)).collect(),
                OutDest::Exchange { name, key } => self
                    .with_view(|v| v.route(name, key, &m.info.headers))
                    .unwrap_or_default(),
            };
            if row.kind == OutKind::DeadLetter {
                metrics::counter!("sprig_queue_published_total", "path" => "dead_letter")
                    .increment(targets.len() as u64);
            }
            for q in targets {
                let (tx, rx) = oneshot::channel();
                waits.push(rx);
                let item = (
                    Incoming {
                        msg: Arc::clone(&m),
                        msg_id: row.out_id,
                        dedup: true,
                        deaths: deaths.clone(),
                    },
                    Some(tx),
                );
                match per_queue.iter_mut().find(|(d, _)| d.id == q.id) {
                    Some((_, items)) => items.push(item),
                    None => per_queue.push((q, vec![item])),
                }
            }
        }
        for (q, items) in per_queue {
            // A closed slot drops the replies: their waits fail below.
            let _ = self.slot(&q).send(Cmd::Enqueue(items));
        }
        for w in waits {
            match w.await {
                Ok(Ok(())) => {}
                // A full queue refuses the message: done, as for a publish.
                Ok(Err(e)) if e.code == MqCode::QueueFull => {}
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(MqError::new(MqCode::OwnerMoved, "owner stopped")),
            }
        }
        Ok(())
    }

    /// One pass over a store's outbox; `release`: move due delayed
    /// messages first (the lease holder only). `publish_before`: with the
    /// feed-driven forwarder on (`queue.forwarder = feed`), transactional
    /// publishes are taken only below this id (older than the fallback
    /// delay); the feed forwards the rest in commit order.
    async fn forward_store(
        self: &Arc<Self>,
        store: &Arc<dyn MsgStore>,
        part: u32,
        now_ms: i64,
        release: bool,
        publish_before: Option<crate::store::MsgId>,
    ) -> usize {
        if release && let Err(e) = store.release_due(now_ms, 500).await {
            tracing::debug!(error = %e, "delayed release failed");
        }
        let rows = match publish_before {
            _ if part != 0 => store.outbox_part(part, 500).await,
            Some(b) => store.outbox_due(500, b).await,
            None => store.outbox(500).await,
        };
        let mut rows = match rows {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!(error = %e, "outbox read failed");
                return 0;
            }
        };
        // Late transactional publishes are the feed's while it
        // runs (it forwards them in commit order); only those past the
        // longer delay are taken, in case the feed gave up on them.
        if let Some(b) = publish_before
            && rows.iter().any(|r| r.kind == OutKind::Publish)
            && let Some(e) = self.engine.upgrade()
            && e.deps.catalog.feed_forwarder_runs(&self.r).await
        {
            let qs = e.deps.catalog.settings(&self.r);
            let wait = qs.forward_fallback_ms.max(FALLBACK_WHILE_FEED_RUNS_MS);
            let hold = crate::store::msg_id_floor(
                now_ms.saturating_sub(i64::try_from(wait).unwrap_or(i64::MAX)),
            );
            drop(e);
            if hold < b {
                rows = match store.outbox_due(500, hold).await {
                    Ok(r) => r,
                    Err(e) => {
                        tracing::debug!(error = %e, "outbox read failed");
                        return 0;
                    }
                };
            }
        }
        if rows.is_empty() {
            return 0;
        }
        // Rows routed now (dead letters, due delayed messages) need the
        // latest bindings: they may have been declared through another
        // gateway a moment ago.
        if rows
            .iter()
            .any(|r| matches!(r.dest, OutDest::Exchange { .. }))
            && let Some(e) = self.engine.upgrade()
            && let Err(err) = e.deps.catalog.refresh(&self.r).await
        {
            tracing::debug!(error = %err, "outbox forward deferred: catalog unavailable");
            return 0;
        }
        let n = rows.len();
        if publish_before.is_some() {
            let late = rows.iter().filter(|r| r.kind == OutKind::Publish).count();
            if late > 0 {
                metrics::counter!("sprig_queue_forward_fallback_total").increment(late as u64);
            }
        }
        match self.forward(&rows).await {
            Ok(()) => {
                let ids: Vec<_> = rows.iter().map(|r| r.out_id).collect();
                if let Err(e) = store.outbox_part_done(part, &ids).await {
                    tracing::debug!(error = %e, "outbox cleanup failed");
                }
                n
            }
            Err(e) => {
                tracing::debug!(error = %e, "outbox forward deferred");
                0
            }
        }
    }

    /// The forwarder: this vhost's memory store always, its durable store
    /// while holding a forwarder lease. The durable store's outbox is in
    /// parts (SE1657: 0 the tenant unit's, one per shard of split queues),
    /// each with its own lease, held only where the part's unit is led
    /// ([`Leases::may_hold`]); part 0's holder also releases delayed
    /// messages. Each part's holder trims that part's forward ledger.
    async fn forwarder(self: Arc<Self>) {
        let Some(e) = self.engine.upgrade() else {
            return;
        };
        let deps = e.deps.clone();
        drop(e);
        let tenant = self.r.tenant;
        let db = self.r.db_id;
        let mut leases: HashMap<u32, CancellationToken> = HashMap::new();
        let mut next_try = 0i64;
        let mut next_purge = 0i64;
        let mut durable: Option<Arc<dyn MsgStore>> = None;
        let mut next_close_check = 0i64;
        // How long the loop sleeps. A vhost stays open on a
        // gateway once used, and every lease holder read its outbox and its
        // delayed messages five times a second: at 10,000 members, tens of
        // thousands of statements a second for nothing. With nothing to do
        // the sleep doubles up to IDLE_POLL_MAX_MS, never past the next
        // delayed message's due time; a wake-up or a pass that moved rows
        // goes back to POLL_MS.
        let mut sleep_ms = POLL_MS;
        loop {
            let woken = tokio::select! {
                () = self.stop.cancelled() => break,
                () = self.wake.notified() => true,
                () = tokio::time::sleep(Duration::from_millis(sleep_ms)) => false,
            };
            let now = deps.clock.now_ms();
            let mem: Arc<dyn MsgStore> = Arc::clone(&self.mem) as Arc<dyn MsgStore>;
            let mut moved = 0;
            loop {
                let n = self.forward_store(&mem, 0, now, true, None).await;
                if n == 0 {
                    break;
                }
                moved += n;
            }
            if moved > 0 {
                self.touch(now);
            }
            leases.retain(|_, t| !t.is_cancelled());
            // Unused for `queue.vhost_idle_close_seconds`: close, giving
            // back the leases; the next use opens it again.
            if !woken
                && moved == 0
                && now >= next_close_check
                && (leases.is_empty() || durable.is_some())
                && self.unused()
            {
                let idle = i64::try_from(deps.catalog.settings(&self.r).vhost_idle_close_ms)
                    .unwrap_or(i64::MAX);
                if idle > 0 && now.saturating_sub(self.last_used.load(Ordering::Relaxed)) >= idle {
                    // Only a forwarder lease's holder moves the durable
                    // store's outbox and delayed messages.
                    let held = if leases.is_empty() {
                        None
                    } else {
                        durable.as_ref()
                    };
                    if self.try_close(&deps, held).await {
                        break;
                    }
                    next_close_check = now + crate::idle::RETRY_MS;
                }
            }
            // The parts this gateway forwards: its store's (part 0 alone
            // until the store is opened).
            let parts = durable
                .as_ref()
                .filter(|s| !s.stale())
                .map_or_else(|| vec![0u32], |s| s.outbox_parts());
            if now >= next_try {
                next_try = now + 2_000;
                // A part led elsewhere now (or gone from the map) is given
                // back, so its unit's leader takes it.
                let gone: Vec<u32> = leases
                    .keys()
                    .copied()
                    .filter(|p| {
                        !parts.contains(p)
                            || !deps.leases.may_hold(tenant, forwarder_object(db, *p))
                    })
                    .collect();
                for p in gone {
                    leases.remove(&p);
                    deps.leases.release(tenant, forwarder_object(db, p)).await;
                }
                for &p in &parts {
                    let object = forwarder_object(db, p);
                    if leases.contains_key(&p) || !deps.leases.may_hold(tenant, object) {
                        continue;
                    }
                    if let Ok(Acquired::Mine(t)) = deps.leases.acquire(tenant, object).await {
                        leases.insert(p, t);
                    }
                }
            }
            // Without a lease, a wake-up (this gateway's owner wrote dead
            // letters, or a session committed outbox rows) still forwards
            // at once the parts this gateway may hold: the fast path. The
            // lease holder may forward the same rows; the message ids make
            // the second time a no-op.
            if leases.is_empty() && !woken {
                sleep_ms = POLL_MS;
                continue;
            }
            // A store a shard move left behind is opened again where the
            // tenant's map points now.
            if durable.as_ref().is_none_or(|s| s.stale()) {
                durable = deps.catalog.store(&self.r).await.ok();
            }
            if let Some(s) = &durable {
                let qs = deps.catalog.settings(&self.r);
                let parts = s.outbox_parts();
                let purge = now >= next_purge;
                if purge {
                    next_purge = now + 30_000;
                }
                for &part in &parts {
                    let held = leases.contains_key(&part);
                    let fast = woken && deps.leases.may_hold(tenant, forwarder_object(db, part));
                    if !(held || fast) {
                        continue;
                    }
                    let release = held && part == 0;
                    let before = (part == 0 && qs.forward_feed).then(|| {
                        crate::store::msg_id_floor(now.saturating_sub(
                            i64::try_from(qs.forward_fallback_ms).unwrap_or(i64::MAX),
                        ))
                    });
                    loop {
                        let n = self.forward_store(s, part, now, release, before).await;
                        if n == 0 {
                            break;
                        }
                        moved += n;
                    }
                    // The part's lease holder trims its forward ledger: rows
                    // whose outbox row is gone, older than the longest a
                    // forward that read the row before its delete may still
                    // run; a change exchange's ids after a day. Up to
                    // `LEDGER_PURGE_ROUNDS` batches a pass, so a busy queue's
                    // ledger doesn't outgrow one batch every 30 s.
                    if held && purge {
                        self.trim_ledger(s, part, now).await;
                    }
                }
                if moved > 0 {
                    self.touch(now);
                }
                sleep_ms = if woken || moved > 0 {
                    POLL_MS
                } else {
                    let mut next = (sleep_ms * 2).min(IDLE_POLL_MAX_MS);
                    for st in [s, &mem] {
                        if let Ok(Some(due)) = st.next_due().await {
                            let until = u64::try_from(due.saturating_sub(now)).unwrap_or(0);
                            next = next.min(until.max(POLL_MS));
                        }
                    }
                    next
                };
            }
        }
        for p in leases.into_keys() {
            deps.leases.release(tenant, forwarder_object(db, p)).await;
        }
    }

    /// One trim of outbox part `part`'s forward ledger (its lease holder).
    async fn trim_ledger(&self, s: &Arc<dyn MsgStore>, part: u32, now: i64) {
        let mut trimmed = 0;
        for _ in 0..LEDGER_PURGE_ROUNDS {
            match s
                .purge_ledger_part(part, now - LEDGER_KEEP_MS, now - CHANGE_LEDGER_KEEP_MS)
                .await
            {
                Ok(n) => {
                    trimmed += n;
                    if n < crate::store::LEDGER_PURGE_BATCH {
                        break;
                    }
                }
                Err(e) => {
                    tracing::debug!(part, error = %e, "forward ledger trim failed");
                    break;
                }
            }
        }
        if trimmed > 0 {
            tracing::debug!(part, rows = trimmed, "forward ledger trimmed");
        }
    }

    /// Hands a queue's owner to gateway `to` (the owner follows its
    /// consumers): records the move, then tells the owner, which drains
    /// its batch and gives the slot its waiting commands to relay there.
    async fn move_owner(self: Arc<Self>, queue: u64, to: String) {
        let Some(e) = self.engine.upgrade() else {
            return;
        };
        let (Some(pl), Some(_)) = (&e.deps.placement, &e.deps.peers) else {
            return;
        };
        if !pl.candidates(self.r.tenant, queue).await.contains(&to) {
            return;
        }
        pl.prefer(self.r.tenant, queue, &to, e.deps.clock.now_ms())
            .await;
        if let Some(h) = self.slot_of(queue) {
            tracing::info!(queue, to = %to, "queue owner follows its consumers");
            let _ = h.send(Cmd::HandOff(to));
        }
    }

    async fn supervise(self: Arc<Self>, mut rx: mpsc::UnboundedReceiver<OwnerEvent>) {
        loop {
            let ev = tokio::select! {
                () = self.stop.cancelled() => return,
                ev = rx.recv() => match ev { Some(e) => e, None => return },
            };
            match ev {
                OwnerEvent::Outbox => self.wake.notify_one(),
                OwnerEvent::Stopped { queue, .. } => {
                    let mut o = lock(&self.owners);
                    if o.get(&queue).is_some_and(|h| !h.alive()) {
                        o.remove(&queue);
                    }
                }
                OwnerEvent::MoveWanted { queue, to } => {
                    let v = Arc::clone(&self);
                    tokio::spawn(async move { v.move_owner(queue, to).await });
                }
                OwnerEvent::AutoDelete { queue } => {
                    if let Some(q) = self.queue_by_id(queue) {
                        let v = Arc::clone(&self);
                        tokio::spawn(async move { v.drop_queue(&q).await });
                    }
                }
                OwnerEvent::Ready { queue, ready } => {
                    // Temporary queues (top bit) are never instances.
                    if queue >> 63 == 0
                        && let Some(e) = self.engine.upgrade()
                        && let Some(h) = e.ready_hook.get()
                        && let Some(q) = self.queue_by_id(queue)
                    {
                        h.ready(&self.r, &q.name, queue, ready);
                    }
                }
            }
        }
    }
}

/// Where a slot's owner runs.
enum Plan {
    /// Here, under the lease.
    Local {
        lost: CancellationToken,
        store: Arc<dyn MsgStore>,
    },
    /// Here, in memory (a temporary queue of this gateway).
    Temp,
    /// On that gateway, through the relay.
    Remote(String),
}

/// The forwarder lease's object id: this bit plus the database id.
pub const FORWARDER_OBJECT: u64 = 1 << 62;

/// The lease object of database `db`'s forwarder of outbox part `part`
/// (SE1657): [`FORWARDER_OBJECT`] | part << 32 | db; part 0's is the
/// vhost's forwarder lease as before.
#[must_use]
pub const fn forwarder_object(db: u32, part: u32) -> u64 {
    FORWARDER_OBJECT | ((part as u64) << 32) | db as u64
}

/// The outbox part a forwarder lease object names (`None`: not a
/// forwarder's).
#[must_use]
pub const fn forwarder_part(object: u64) -> Option<u32> {
    if object & (3 << 62) == FORWARDER_OBJECT {
        Some(((object >> 32) & 0x3FFF_FFFF) as u32)
    } else {
        None
    }
}

/// How long a forward-ledger row stays after its outbox row is gone: a
/// forward that read the row before it was deleted finishes (or times
/// out, `amqp.publish_timeout_ms` at most 10 minutes) well within it.
pub const LEDGER_KEEP_MS: i64 = 900_000;

/// How long a forward-ledger row of a change exchange's message id
/// ([`crate::store::is_change_id`]) stays. Its forwarder
/// checkpoints at most every second, after what it published, and after a
/// restart publishes again what came after the checkpoint; the ledger
/// keeps those publishes no-ops, even when the messages were consumed
/// meanwhile, as long as the forwarder comes back within this time: a
/// day covers a worker fleet that is down overnight, not only the
/// seconds a job's lease takes to move.
pub const CHANGE_LEDGER_KEEP_MS: i64 = 86_400_000;

/// Purge batches ([`crate::store::LEDGER_PURGE_BATCH`] rows each) one
/// trim pass runs at most, every 30 s.
pub const LEDGER_PURGE_ROUNDS: u32 = 20;

/// Delivers to a local connection, counting credit for re-attachment.
pub(crate) struct LocalSink {
    pub(crate) events: EventSender,
    pub(crate) rec: Arc<ConsumerRec>,
    pub(crate) vhost: Weak<VShared>,
}

impl DeliverySink for LocalSink {
    fn deliver(&self, consumer: ConsumerId, d: Delivery) -> bool {
        if !self.rec.no_ack {
            lock(&self.rec.held).insert(d.id);
        }
        let _ = self
            .rec
            .credit_out
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |c| {
                Some(c.saturating_sub(1))
            });
        self.events.deliver(consumer, d)
    }

    fn cancelled(&self, consumer: ConsumerId, reason: MqError) {
        let Some(v) = self.vhost.upgrade() else {
            return;
        };
        if reason.code == MqCode::OwnerMoved && !v.stop.is_cancelled() {
            v.reattach(consumer, Arc::clone(&self.rec));
        } else {
            v.consumer_gone(consumer, reason);
        }
    }

    fn drained(&self, consumer: ConsumerId, credit: u32) {
        let _ = self
            .rec
            .credit_out
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |c| {
                Some(c.saturating_sub(credit))
            });
        self.events.drained(consumer, credit);
    }
}

pub(crate) struct Inner {
    pub(crate) deps: EngineDeps,
    /// Acknowledgements inside SQL sessions' open transactions, by
    /// session: told to their owners when the transaction ends.
    pub(crate) txn_holds: Mutex<HashMap<u64, Vec<(i64, crate::token::TokenData)>>>,
    /// Vhosts (tenant, database) whose engine-stored outbox a session's
    /// open transaction wrote: their forwarders are woken when it ends.
    pub(crate) txn_wakes: Mutex<HashMap<u64, Vec<(i64, u64, u32)>>>,
    pub(crate) vhosts: Mutex<HashMap<(u64, u32), Arc<VShared>>>,
    temp_ids: AtomicU64,
    pub(crate) stop: CancellationToken,
    /// Told of queues becoming ready or empty (fan-in's ready index).
    ready_hook: std::sync::OnceLock<Arc<dyn ReadyHook>>,
}

impl Inner {
    /// A new temporary queue id: the top bit, this gateway's slot, a
    /// counter.
    pub(crate) fn temp_id(&self) -> u64 {
        (1 << 63)
            | (u64::from(self.deps.slot & 0x7ffff) << 44)
            | self.temp_ids.fetch_add(1, Ordering::Relaxed)
    }

    /// The vhost of `r` on this gateway, opened (its forwarder and
    /// supervisor started) if it isn't; either way it counts as used now.
    pub(crate) fn vshared(self: &Arc<Self>, r: &VhostRef) -> Arc<VShared> {
        let now = self.deps.clock.now_ms();
        let mut g = lock(&self.vhosts);
        if let Some(v) = g.get(&(r.tenant, r.db_id)) {
            v.touch(now);
            return Arc::clone(v);
        }
        let (etx, erx) = mpsc::unbounded_channel();
        let v = Arc::new(VShared {
            r: r.clone(),
            engine: Arc::downgrade(self),
            temp: Mutex::new(TempSet::default()),
            mem: Arc::new(MemStore::new()),
            conns: Mutex::new(HashMap::new()),
            consumers: Mutex::new(HashMap::new()),
            owners: Mutex::new(HashMap::new()),
            events: etx,
            wake: Arc::new(Notify::new()),
            blocked: std::sync::atomic::AtomicBool::new(false),
            quota: Mutex::new((0, 0)),
            stop: self.stop.child_token(),
            last_used: AtomicI64::new(now),
        });
        g.insert((r.tenant, r.db_id), Arc::clone(&v));
        drop(g);
        metrics::gauge!("sprig_queue_vhosts_open").increment(1.0);
        tokio::spawn(Arc::clone(&v).supervise(erx));
        tokio::spawn(Arc::clone(&v).forwarder());
        v
    }
}

/// The queue engine of a gateway.
pub struct QueueEngine {
    pub(crate) inner: Arc<Inner>,
}

impl std::fmt::Debug for QueueEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueueEngine").finish_non_exhaustive()
    }
}

impl QueueEngine {
    /// An engine over `deps`.
    #[must_use]
    pub fn new(deps: EngineDeps) -> Self {
        Self {
            inner: Arc::new(Inner {
                deps,
                txn_holds: Mutex::new(HashMap::new()),
                txn_wakes: Mutex::new(HashMap::new()),
                vhosts: Mutex::new(HashMap::new()),
                temp_ids: AtomicU64::new(1),
                stop: CancellationToken::new(),
                ready_hook: std::sync::OnceLock::new(),
            }),
        }
    }

    /// Sets the hook told of queues becoming ready or empty (once; later
    /// calls are ignored).
    pub fn set_ready_hook(&self, hook: Arc<dyn ReadyHook>) {
        let _ = self.inner.ready_hook.set(hook);
    }

    /// Stops every owner and forwarder (the gateway is stopping); their
    /// leases are given back.
    pub fn shutdown(&self) {
        self.inner.stop.cancel();
        for v in lock(&self.inner.vhosts).values() {
            v.stop.cancel();
            for h in lock(&v.owners).values() {
                let _ = h.send(Cmd::Stop);
            }
        }
    }

    /// Sends `connection.blocked` (or unblocked) to every connection: the
    /// tests' stand-in for quotas and write back-pressure.
    pub fn set_blocked(&self, blocked: bool) {
        for v in lock(&self.inner.vhosts).values() {
            for tx in lock(&v.conns).values() {
                let _ = tx.send(if blocked {
                    sprig_proto_amqp::backend::Event::Blocked("low on disk".into())
                } else {
                    sprig_proto_amqp::backend::Event::Unblocked
                });
            }
        }
    }

    pub(crate) fn vshared(&self, r: &VhostRef) -> Arc<VShared> {
        self.inner.vshared(r)
    }

    /// How many vhosts this gateway has open (an idle one closes after
    /// `queue.vhost_idle_close_seconds`).
    #[must_use]
    pub fn open_vhosts(&self) -> usize {
        lock(&self.inner.vhosts).len()
    }

    /// Whether this gateway has the vhost of a tenant database open.
    #[must_use]
    pub fn is_open(&self, tenant: u64, db_id: u32) -> bool {
        lock(&self.inner.vhosts).contains_key(&(tenant, db_id))
    }

    /// The vhost of a tenant database, if this gateway has opened it.
    pub(crate) fn vhost_of(&self, tenant: u64, db_id: u32) -> Option<Arc<VShared>> {
        lock(&self.inner.vhosts).get(&(tenant, db_id)).cloned()
    }

    /// Wakes the forwarder of a vhost (after a transactional publish
    /// committed).
    pub fn wake_forwarder(&self, tenant: u64, db_id: u32) {
        if let Some(v) = self.vhost_of(tenant, db_id) {
            v.wake.notify_one();
        }
    }
}

#[async_trait]
impl QueueBackend for QueueEngine {
    async fn open_vhost(
        &self,
        principal: &Principal,
        vhost: &str,
        conn: ConnKey,
        events: EventSender,
    ) -> Result<Arc<dyn Vhost>, MqError> {
        let r = self.inner.deps.catalog.open(principal, vhost).await?;
        self.inner.deps.catalog.refresh(&r).await?;
        let v = self.vshared(&r);
        lock(&v.conns).insert(conn, events);
        Ok(Arc::new(crate::vhost::ConnVhost::new(v, conn)))
    }
}
