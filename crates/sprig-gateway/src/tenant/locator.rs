//! Where a tenant is, as the gateway finds it: the shard map
//! `shardmaps/<tenant>/0` in its home DC's tier names its cluster
//! (`engine-only` for every tenant, SE445), and the gateway follows that
//! map's role and changes.
//!
//! **Remote homes.** A tenant's map lives in its home DC's tier. When this
//! DC has no home map for the tenant (it was never homed here, or it moved
//! away, leaving a `quarantined` forwarding map), the locator reads the
//! directory entry's `home_dc` and the home DC's map from that DC's tier of
//! the one etcd (single-etcd mode; otherwise the relay's `RemoteMaps`), and
//! follows that map from then on. A followed map that turns `quarantined`
//! makes the locator read the directory again.
//!
//! **MariaDB pools.** None (SE1216); the catalog is the engine's records,
//! found by tenant, with no endpoint to locate (SE1720).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use sprig_catalog::placement::{MapRole, ShardMap};
use sprig_common::ids::{ClusterId, DcId, TenantId};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_meta::{Consistency, MetaStore, Mirror, Record, Tier, TierView};
use tokio::sync::watch;

/// The cluster a tenant's shard map names when its DC has no MariaDB
/// cluster (the controller places it so): nothing of it reaches MariaDB.
pub const ENGINE_ONLY_CLUSTER: &str = "engine-only";

/// [`ENGINE_ONLY_CLUSTER`] as a cluster id: the cluster every tenant
/// session is on (a login carried it as its backend target until P3 slice
/// 16).
///
/// # Panics
/// Never: the placeholder's name is a valid cluster id.
#[must_use]
pub fn engine_only_cluster() -> sprig_common::ids::ClusterId {
    sprig_common::ids::ClusterId::new(ENGINE_ONLY_CLUSTER)
        .expect("the engine-only placeholder is a cluster id")
}

/// Finds tenants' catalogs and data clusters (see the module docs).
pub struct GatewayLocator {
    dc: Arc<dyn MetaStore>,
    clusters: Mutex<HashMap<TenantId, ClusterId>>,
    /// Every tenant map in this DC tier (`shardmaps/`), fed by a watch,
    /// started at first use: holds and moves.
    maps: OnceLock<Mirror>,
    /// The same for other DCs' tiers, for tenants homed there.
    remote_maps: Mutex<HashMap<DcId, Mirror>>,
    /// The global tier, for directory entries; `None`: this DC only.
    global: Option<Arc<dyn MetaStore>>,
    /// Where each tenant's map is followed, and traffic counts.
    routing: Arc<crate::dc::DcRouting>,
    /// When a tenant's home was last read again after its map turned
    /// `quarantined` (at most once a second).
    refreshed: Mutex<HashMap<TenantId, std::time::Instant>>,
    /// Decoded maps by key and etcd revision: every statement reads its
    /// tenant's map three times (holds, roles, the maps token), and
    /// decoding the record each time was a tenth of a MongoDB point read's
    /// gateway CPU.
    decoded: Mutex<HashMap<String, (u64, Arc<ShardMap>)>>,
}

impl std::fmt::Debug for GatewayLocator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayLocator")
            .field("dc", self.dc.tier())
            .finish_non_exhaustive()
    }
}

impl GatewayLocator {
    /// A locator reading shard maps from `dc`, the tier of `my_dc` (this
    /// gateway's DC).
    #[must_use]
    pub fn new(dc: Arc<dyn MetaStore>, my_dc: DcId) -> Self {
        Self {
            remote_maps: Mutex::new(HashMap::new()),
            global: None,
            routing: crate::dc::DcRouting::new(my_dc),
            refreshed: Mutex::new(HashMap::new()),
            decoded: Mutex::new(HashMap::new()),
            dc,
            clusters: Mutex::new(HashMap::new()),
            maps: OnceLock::new(),
        }
    }

    /// The same locator, reading tenants' home DCs from `global`'s
    /// directory, with `routing` noting each home.
    #[must_use]
    pub fn with_homes(
        mut self,
        global: Arc<dyn MetaStore>,
        routing: Arc<crate::dc::DcRouting>,
    ) -> Self {
        self.global = Some(global);
        self.routing = routing;
        self
    }

    /// The routing state (traffic counts, homes).
    #[must_use]
    pub fn routing(&self) -> &Arc<crate::dc::DcRouting> {
        &self.routing
    }

    /// This gateway's DC.
    fn my_dc(&self) -> &DcId {
        self.routing.dc()
    }

    /// The map mirror of DC `dc`.
    fn maps_of(&self, dc: &DcId) -> Mirror {
        if dc == self.my_dc() {
            return self.maps().clone();
        }
        self.remote_maps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(dc.clone())
            .or_insert_with(|| {
                let tier = Tier::Dc(dc.clone());
                let prefix = tier.key("shardmaps/").unwrap_or_else(|_| tier.root());
                Mirror::spawn(TierView::over(&self.dc, tier), prefix)
            })
            .clone()
    }

    /// `tenant`'s map in DC `dc`, from the mirror.
    fn mirrored_map_arc(&self, dc: &DcId, tenant: TenantId) -> Option<Arc<ShardMap>> {
        let key = ShardMap::catalog_key(&Tier::Dc(dc.clone()), tenant).ok()?;
        let kv = self.maps_of(dc).get(&key)?;
        self.decode_map(key.as_str(), kv.mod_revision, &kv.value)
    }

    /// The map record `value` at `key`, decoded once per revision.
    fn decode_map(&self, key: &str, rev: u64, value: &[u8]) -> Option<Arc<ShardMap>> {
        if let Some((r, m)) = self
            .decoded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            && *r == rev
        {
            return Some(Arc::clone(m));
        }
        let m = Arc::new(Record::<ShardMap>::decode(value).ok()?.body);
        self.decoded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.to_owned(), (rev, Arc::clone(&m)));
        Some(m)
    }

    /// The role of the map this gateway follows for `tenant` (a
    /// `quarantined` map is a fenced copy); `None` until it has loaded.
    #[must_use]
    pub fn followed_role(&self, tenant: TenantId) -> Option<MapRole> {
        self.mirrored_map_arc(&self.home_of(tenant), tenant)
            .map(|m| m.role)
    }

    /// The DC whose map this gateway follows for `tenant`: its home as last
    /// read, else this DC.
    #[must_use]
    pub fn home_of(&self, tenant: TenantId) -> DcId {
        self.routing.home(tenant)
    }

    /// Reads `tenant`'s home DC from the directory again (a followed map
    /// turned `quarantined`), at most once a second per tenant.
    async fn refresh_home(&self, tenant: TenantId) {
        let Some(global) = &self.global else {
            return;
        };
        {
            let mut r = self
                .refreshed
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let now = std::time::Instant::now();
            if r.get(&tenant)
                .is_some_and(|t| now.duration_since(*t) < std::time::Duration::from_secs(1))
            {
                return;
            }
            r.insert(tenant, now);
        }
        match sprig_shard::home::read_home(&**global, tenant).await {
            Ok(Some(e)) => {
                if e.home_dc != self.home_of(tenant) {
                    tracing::info!(%tenant, home = %e.home_dc, "tenant homed in another DC now; following its map there");
                }
                // Start the mirror early, so the next statement finds it.
                let _ = self.maps_of(&e.home_dc);
                self.routing.set_home(tenant, e.home_dc);
            }
            Ok(None) => {}
            Err(e) => tracing::debug!(%tenant, error = %e, "can't read the tenant's home DC"),
        }
    }

    /// Follows `tenant`'s home DC: reads the directory again when the
    /// followed map isn't `home` (it turned `quarantined`, or this DC's
    /// copy is a standby).
    pub async fn follow_home(&self, tenant: TenantId) {
        let dc = self.home_of(tenant);
        let map = self.mirrored_map_arc(&dc, tenant);
        if map.as_ref().is_none_or(|m| m.role != MapRole::Home) && self.global.is_some() {
            self.refresh_home(tenant).await;
        }
    }

    /// The DC `tenant` is followed in and its map mirror's generation:
    /// while both stay the same, so does everything the mirror says about
    /// the tenant's maps.
    #[must_use]
    pub fn maps_generation(&self, tenant: TenantId) -> (DcId, u64) {
        let dc = self.home_of(tenant);
        let g = self.maps_of(&dc).generation();
        (dc, g)
    }

    /// Changes whenever a map in the DC `tenant` is followed in changes.
    #[must_use]
    pub fn placement_changes_for(&self, tenant: TenantId) -> watch::Receiver<u64> {
        self.maps_of(&self.home_of(tenant)).changes()
    }

    fn maps(&self) -> &Mirror {
        self.maps.get_or_init(|| {
            let prefix = self
                .dc
                .tier()
                .key("shardmaps/")
                .unwrap_or_else(|_| self.dc.tier().root());
            Mirror::spawn(self.dc.clone(), prefix)
        })
    }

    /// The cluster holding `tenant`'s catalog (and, by default, its data),
    /// read from the shard map and remembered for [`Self::cached_cluster`].
    ///
    /// # Errors
    /// 39072 if the tenant has no catalog in this DC; the store's errors.
    pub async fn cluster(&self, tenant: TenantId) -> Result<ClusterId> {
        let key = ShardMap::catalog_key(self.dc.tier(), tenant)?;
        let local = match self.dc.get(&key, Consistency::Serializable).await? {
            Some(kv) => Some(Record::<ShardMap>::decode(&kv.value)?.body),
            None => None,
        };
        let map = match local {
            Some(m) if m.role == MapRole::Home || self.global.is_none() => {
                self.routing.set_home(tenant, self.my_dc().clone());
                m
            }
            // Not homed here: the directory names the home.
            local => match self.remote_map(tenant).await {
                Ok(m) => m,
                // The directory or the home's tier can't be read: a
                // forwarding map still points at the cluster.
                Err(e) => match local {
                    Some(m) => m,
                    None => return Err(e),
                },
            },
        };
        let cluster = map
            .catalog_cluster()
            .cloned()
            .ok_or_else(|| not_here(tenant))?;
        self.clusters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(tenant, cluster.clone());
        Ok(cluster)
    }

    /// `tenant`'s map in its home DC, from the directory entry's
    /// `home_dc`; notes the home.
    async fn remote_map(&self, tenant: TenantId) -> Result<ShardMap> {
        let Some(global) = &self.global else {
            return Err(not_here(tenant));
        };
        let entry = sprig_shard::home::read_home(&**global, tenant)
            .await?
            .ok_or_else(|| not_here(tenant))?;
        let home = entry.home_dc;
        let store = TierView::over(&self.dc, Tier::Dc(home.clone()));
        let key = ShardMap::catalog_key(store.tier(), tenant)?;
        let kv = store
            .get(&key, Consistency::Serializable)
            .await?
            .ok_or_else(|| not_here(tenant))?;
        let map = Record::<ShardMap>::decode(&kv.value)?.body;
        let _ = self.maps_of(&home);
        self.routing.set_home(tenant, home);
        Ok(map)
    }

    /// The cluster last read for `tenant`, without I/O. Logins call it:
    /// the catalog load that precedes every login read the shard map.
    #[must_use]
    pub fn cached_cluster(&self, tenant: TenantId) -> Option<ClusterId> {
        self.clusters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&tenant)
            .cloned()
    }

    /// This DC's tier (shard maps).
    #[must_use]
    pub fn dc_store(&self) -> Arc<dyn MetaStore> {
        Arc::clone(&self.dc)
    }
}

fn not_here(tenant: TenantId) -> SprigError {
    SprigError::new(
        SprigCode::TenantNotReady,
        format!(
            "tenant {tenant} has no catalog in this data center (not bootstrapped, or homed in \
             another DC, which needs the relay)"
        ),
    )
}
