//! The engine-only locator and the catalog shard map's marker.

#![allow(clippy::unwrap_used)]

use sprig_common::ids::DcId;
use sprig_meta::{MemStore, Op, Tier, Txn};

use super::*;

#[tokio::test]
async fn no_tenant_has_a_mariadb_catalog() {
    let e = EngineCatalogs.writer(TenantId(7)).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::CatalogUnavailable));
    assert!(EngineCatalogs.held_by(TenantId(7)).await.unwrap().is_none());
    not_held(&EngineCatalogs, TenantId(7)).await.unwrap();
}

#[tokio::test]
async fn the_catalog_map_names_its_cluster() {
    let dc = MemStore::new(Tier::Dc(DcId::new("cat-a").unwrap()));
    assert!(catalog_cluster(&dc, TenantId(9)).await.unwrap().is_none());
    let cluster = ClusterId::new(crate::tenants::ENGINE_ONLY_CLUSTER).unwrap();
    let map = ShardMap::catalog(TenantId(9), cluster.clone(), 1);
    dc.txn(Txn {
        when: vec![],
        then: vec![Op::Put {
            key: ShardMap::catalog_key(dc.tier(), TenantId(9)).unwrap(),
            value: Record::new(map).encode().unwrap(),
            lease: None,
        }],
        otherwise: vec![],
    })
    .await
    .unwrap();
    assert_eq!(
        catalog_cluster(&dc, TenantId(9)).await.unwrap(),
        Some(cluster)
    );
}
