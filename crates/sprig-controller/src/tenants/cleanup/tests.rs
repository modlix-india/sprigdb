//! The deleted tenant's records: exact ids only (tenant 3 next to 30, 31
//! and 300).

#![allow(clippy::unwrap_used)]

use sprig_meta::conformance::unique_tier;
use sprig_meta::{Consistency, MemStore};

use super::*;

const NEIGHBOURS: [u64; 4] = [3, 30, 31, 300];

fn rels(t: u64) -> Vec<String> {
    vec![
        format!("shardmaps/{t}/0"),
        format!("shardmaps/{t}/902"),
        format!("pins/{t}"),
        format!("promotions/{t}"),
        format!("feed/ownership/{t}/0/00000000000000000003"),
        format!("feed/subs/{t}/orders"),
        format!("feed/checkpoints/{t}/orders"),
        format!("logic/schedules/{t}/7"),
        format!("mover/shard-locks/{t}/g902s1"),
        format!("doc-acks/{t}/gw1"),
        format!("doc-publish/{t}"),
    ]
}

async fn put(store: &dyn MetaStore, rel: &str, value: &[u8]) {
    let r = store
        .txn(Txn {
            when: Vec::new(),
            then: vec![Op::Put {
                key: store.tier().key(rel).unwrap(),
                value: value.to_vec(),
                lease: None,
            }],
            otherwise: Vec::new(),
        })
        .await
        .unwrap();
    assert!(r.succeeded);
}

async fn exists(store: &dyn MetaStore, rel: &str) -> bool {
    store
        .get(&store.tier().key(rel).unwrap(), Consistency::Linearizable)
        .await
        .unwrap()
        .is_some()
}

#[tokio::test]
async fn only_the_tenants_own_keys_go() {
    let store = MemStore::new(unique_tier());
    for t in NEIGHBOURS {
        for rel in rels(t) {
            put(&store, &rel, b"x").await;
        }
    }
    put(&store, "pins/30x", b"x").await;
    let n = purge_meta(&store, TenantId(3), &[]).await.unwrap();
    assert_eq!(n, rels(3).len());
    for rel in rels(3) {
        assert!(!exists(&store, &rel).await, "{rel} left");
    }
    for t in [30, 31, 300] {
        for rel in rels(t) {
            assert!(exists(&store, &rel).await, "{rel} of tenant {t} deleted");
        }
    }
    assert!(exists(&store, "pins/30x").await);
    // Idempotent: a second run (after a crash) finds nothing.
    assert_eq!(purge_meta(&store, TenantId(3), &[]).await.unwrap(), 0);
    // A failed guard deletes nothing.
    let guard = vec![Cmp::Missing(store.tier().key("pins/30").unwrap())];
    let e = purge_meta(&store, TenantId(30), &guard).await.unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::NotLeader));
    assert!(exists(&store, "pins/30").await);
}

#[test]
fn prefixes_end_with_a_slash() {
    for p in meta_prefixes(TenantId(3)) {
        assert!(p.ends_with("/3/"), "{p}");
    }
    assert!(
        meta_prefixes(TenantId(3)).contains(&"inherit-instances/3/".to_owned()),
        "a deleted member's instance index entries go with it"
    );
    assert!(meta_prefixes(TenantId(3)).contains(&"inherit-xo/3/".to_owned()));
    assert!(meta_prefixes(TenantId(3)).contains(&"doc-acks/3/".to_owned()));
    assert_eq!(
        meta_keys(TenantId(3)),
        ["pins/3", "promotions/3", "doc-publish/3"]
    );
}
