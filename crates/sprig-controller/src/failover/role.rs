//! The DC lease and the internal services in the controller role: what
//! [`crate::serve`] starts.
//!
//! On every controller of a DC:
//!
//! - the DC lease ([`DcLease`]), renewed every TTL/4; the DC leader takes
//!   a new one when there is none;
//! - the internal services on `[controller] internal_addr`
//!   ([`super::service`]: `Permits.Renew`, `Peer.Ping`), published in the
//!   controller's registration.
//!
//! On the DC leader, the `dc_observe` loop publishes `dc-observe/<dc>`
//! (this DC's controllers) every 5 s, which the latency prober reads.
//!
//! (The tenant DC failover went with K3 in P3 slice 13: the global
//! `dc_failover` decision, promotions to standby DCs, the `recovery` and
//! `tenant_promote` loops, the returning DC's fences and traffic steps, and
//! the standby lags.)

use std::net::SocketAddr;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use sprig_common::ids::DcId;
use sprig_common::time::Clock;
use sprig_common::{CancellationToken, Result};
use sprig_meta::dclease::DcLease;
use sprig_meta::{MetaStore, Op, Record, Tier, TierView, Txn};
use sprig_settings::LiveSettings;
use tokio::sync::watch;

use super::observe::{ObserveTargets, targets_key};
use super::service::{Internal, router};
use super::settings::FailoverSettings;
use crate::runtime::{LoopCx, LoopTier, MetaEvent, Outcome, Reconciler, Status, Stores};

/// The one key of the single-unit loop here.
const UNIT: &str = "dc";
/// `dc-observe/<dc>` is written this often.
const PUBLISH_EVERY: Duration = Duration::from_secs(5);

/// Maps a DC to its tier's store.
pub type DcTiers = Arc<dyn Fn(&DcId) -> Arc<dyn MetaStore> + Send + Sync>;

/// The DC lease and the internal services of one controller (see the
/// module docs).
pub struct FailoverRole {
    dc: DcId,
    node: String,
    stores: Stores,
    clock: Arc<dyn Clock>,
    live: Option<LiveSettings>,
    single_etcd: bool,
    lease: Arc<DcLease>,
    internal_url: RwLock<Option<String>>,
}

impl std::fmt::Debug for FailoverRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailoverRole")
            .field("dc", &self.dc)
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl FailoverRole {
    /// The role of controller `node` in `dc`. `single_etcd`: one etcd
    /// serves every tier, so [`Self::dc_tiers`] reaches every DC's tier.
    #[must_use]
    pub fn new(
        dc: DcId,
        node: String,
        stores: Stores,
        clock: Arc<dyn Clock>,
        live: Option<LiveSettings>,
        single_etcd: bool,
    ) -> Arc<Self> {
        let settings = resolve(live.as_ref(), &dc);
        let lease = Arc::new(DcLease::new(
            dc.clone(),
            node.clone(),
            Arc::clone(&stores.global),
            Arc::clone(&clock),
            settings.lease_opts(),
        ));
        Arc::new(Self {
            dc,
            node,
            stores,
            clock,
            live,
            single_etcd,
            lease,
            internal_url: RwLock::new(None),
        })
    }

    /// The stores.
    #[must_use]
    pub fn stores(&self) -> &Stores {
        &self.stores
    }

    /// This controller's view of the DC lease.
    #[must_use]
    pub fn lease(&self) -> &Arc<DcLease> {
        &self.lease
    }

    /// The failover settings for `dc` now.
    #[must_use]
    pub fn settings(&self, dc: &DcId) -> FailoverSettings {
        resolve(self.live.as_ref(), dc)
    }

    /// What the internal routes answer from.
    #[must_use]
    pub fn internal(&self) -> Arc<Internal> {
        Arc::new(Internal {
            lease: Arc::clone(&self.lease),
        })
    }

    /// Serves the internal routes (and `extra`) on `listener` until
    /// `stop`; remembers the advertised URL for `dc-observe/<dc>`.
    ///
    /// With `tls` (`[controller] internal_tls`) it
    /// serves mutual TLS and the URL is `https://`.
    #[allow(clippy::needless_pass_by_value)] // the router is consumed by merge
    pub fn serve_internal(
        self: &Arc<Self>,
        listener: tokio::net::TcpListener,
        advertised: &str,
        extra: axum::Router,
        tls: Option<Arc<sprig_common::https::ServerConfig>>,
        stop: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let scheme = if tls.is_some() { "https" } else { "http" };
        *self
            .internal_url
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(format!("{scheme}://{advertised}"));
        let app = router(self.internal()).merge(extra);
        tokio::spawn(async move {
            let r = match tls {
                None => {
                    axum::serve(listener, app)
                        .with_graceful_shutdown(async move { stop.cancelled().await })
                        .await
                }
                Some(cfg) => match sprig_common::https::TlsListener::new(listener, cfg) {
                    Ok(l) => {
                        axum::serve(l, app)
                            .with_graceful_shutdown(async move { stop.cancelled().await })
                            .await
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "internal services can't serve TLS");
                        return;
                    }
                },
            };
            if let Err(e) = r {
                tracing::warn!(error = %e, "internal services stopped");
            }
        })
    }

    /// The background tasks of every controller: the DC lease (taken by
    /// the DC leader, as `status` says) and its gauge. They end at `stop`.
    pub fn spawn(
        self: &Arc<Self>,
        status: &watch::Receiver<Status>,
        stop: &CancellationToken,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let mut tasks = Vec::new();
        let (me, st, s) = (Arc::clone(self), status.clone(), stop.clone());
        tasks.push(tokio::spawn(async move {
            let lease = Arc::clone(&me.lease);
            let leading = move || st.borrow().dc_leader.is_some();
            tokio::select! {
                () = s.cancelled() => {}
                () = lease.run(leading) => {}
            }
        }));
        let (me, s) = (Arc::clone(self), stop.clone());
        tasks.push(tokio::spawn(async move {
            while !s.is_cancelled() {
                #[allow(clippy::cast_precision_loss)] // a gauge
                metrics::gauge!("sprig_controller_dc_lease_remaining_seconds").set(
                    me.lease.valid_until().map_or(0.0, |u| {
                        u.saturating_duration_since(me.clock.now()).as_secs_f64()
                    }),
                );
                tokio::select! {
                    () = s.cancelled() => {}
                    () = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        }));
        tasks
    }

    /// Every DC's tier: views of the one etcd in single-etcd mode; in two
    /// tiers, only this DC's.
    #[must_use]
    pub fn dc_tiers(&self) -> DcTiers {
        let dc = Arc::clone(&self.stores.dc);
        let me = self.dc.clone();
        let single = self.single_etcd;
        Arc::new(move |d: &DcId| {
            if *d == me || !single {
                if *d != me {
                    tracing::debug!(dc = %d, "another DC's tier isn't reachable in two-tier mode");
                }
                return Arc::clone(&dc);
            }
            TierView::over(&dc, Tier::Dc(d.clone()))
        })
    }

    /// `dc-observe/<dc>`: this DC's controllers' internal URLs. (The
    /// writers of its MariaDB clusters went with them.)
    async fn targets(&self) -> Result<ObserveTargets> {
        let mut controllers: Vec<String> =
            sprig_meta::permit::http::internal_addrs(&*self.stores.dc)
                .await?
                .into_iter()
                .map(|a| {
                    if a.contains("://") {
                        a
                    } else {
                        format!("http://{a}")
                    }
                })
                .collect();
        if let Some(me) = self
            .internal_url
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            && !controllers.contains(&me)
        {
            controllers.push(me);
        }
        Ok(ObserveTargets {
            controllers,
            writers: Vec::new(),
        })
    }

    async fn publish(&self) -> Result<()> {
        let t = self.targets().await?;
        self.stores
            .global
            .txn(Txn {
                when: Vec::new(),
                then: vec![Op::Put {
                    key: targets_key(&self.dc)?,
                    value: Record::new(t).encode()?,
                    lease: None,
                }],
                otherwise: Vec::new(),
            })
            .await?;
        Ok(())
    }

    /// The DC-leader loop (`dc_observe`).
    #[must_use]
    pub fn loops(self: &Arc<Self>) -> Vec<crate::runtime::Loop> {
        vec![crate::runtime::Loop::new(Publish {
            role: Arc::clone(self),
        })]
    }
}

fn resolve(live: Option<&LiveSettings>, dc: &DcId) -> FailoverSettings {
    live.map_or_else(FailoverSettings::default, |l| {
        FailoverSettings::resolve(&l.snapshot(), dc)
    })
}

/// The `dc_observe` loop.
struct Publish {
    role: Arc<FailoverRole>,
}

#[async_trait::async_trait]
impl Reconciler for Publish {
    type Key = &'static str;

    fn name(&self) -> &'static str {
        "dc_observe"
    }

    fn tier(&self) -> LoopTier {
        LoopTier::DcLeader
    }

    fn keys_for(&self, _ev: &MetaEvent) -> Vec<Self::Key> {
        vec![UNIT]
    }

    async fn all_keys(&self, _cx: &LoopCx) -> Result<Vec<Self::Key>> {
        Ok(vec![UNIT])
    }

    async fn reconcile(&self, cx: &LoopCx, _key: &Self::Key) -> Result<Outcome> {
        cx.leader()?;
        self.role.publish().await?;
        Ok(Outcome::RequeueAfter(PUBLISH_EVERY))
    }
}

/// Where the internal services listen and what they publish.
///
/// # Errors
/// 39998 if the address can't be bound.
pub async fn bind(
    addr: SocketAddr,
    advertise: Option<&str>,
) -> Result<(tokio::net::TcpListener, String)> {
    let l = tokio::net::TcpListener::bind(addr).await.map_err(|e| {
        sprig_common::SprigError::new(
            sprig_common::SprigCode::ConfigInvalid,
            format!("[controller] internal_addr {addr} can't be bound: {e}"),
        )
    })?;
    let bound = l
        .local_addr()
        .map_err(|e| sprig_common::SprigError::internal(e.to_string()))?;
    let adv = advertise.map_or_else(|| crate::registration::advertised(bound), str::to_owned);
    Ok((l, adv))
}
