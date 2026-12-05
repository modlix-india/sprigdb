#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use serde_json::json;
use sprig_meta::MemStore;

use super::*;

const T: TenantId = TenantId(42);

fn dc(s: &str) -> DcId {
    DcId::new(s).unwrap()
}

/// A global tier holding tenant 42's entry, homed in mum1.
async fn setup(entry: &Value) -> Arc<dyn MetaStore> {
    let store: Arc<dyn MetaStore> = Arc::new(MemStore::new(Tier::Global));
    store
        .txn(Txn {
            when: vec![],
            then: vec![Op::Put {
                key: directory_key(T).unwrap(),
                value: serde_json::to_vec(entry).unwrap(),
                lease: None,
            }],
            otherwise: vec![],
        })
        .await
        .unwrap();
    store
}

#[tokio::test]
async fn entries_read_and_change_keeping_unknown_fields() {
    let store = setup(&json!({"v": 1, "tenant_id": 42, "state": "active",
        "home_dc": "mum1", "epoch": 3, "extra": [1],
        "migration": {"to": "fra1", "id": "m1"}}))
    .await;
    let e = read_home(&*store, T).await.unwrap().unwrap();
    assert_eq!(e.home_dc, dc("mum1"));
    assert_eq!(e.epoch, 3);
    assert_eq!(e.state, "active");
    assert_eq!(e.migration_to(), Some(dc("fra1")));
    assert!(e.residency_allows(&dc("ams1")), "no residency: anywhere");

    let w = update_home(&*store, T, |e| {
        e.raw.insert("pinned_dc".into(), json!("mum1"));
        Ok(true)
    })
    .await
    .unwrap();
    assert_eq!(w.pinned_dc, Some(dc("mum1")));
    let again = read_home(&*store, T).await.unwrap().unwrap();
    assert_eq!(again.pinned_dc, Some(dc("mum1")));
    assert_eq!(again.raw.get("extra"), Some(&json!([1])));

    // `false` leaves the entry as it is.
    let same = update_home(&*store, T, |_| Ok(false)).await.unwrap();
    assert_eq!(same.rev, again.rev);
    assert!(read_home(&*store, TenantId(7)).await.unwrap().is_none());
    assert_eq!(
        update_home(&*store, TenantId(7), |_| Ok(true))
            .await
            .unwrap_err()
            .code(),
        Some(SprigCode::TenantNotReady)
    );
}

#[test]
fn residency_fails_closed() {
    let raw = |v: Value| v.as_object().unwrap().clone();
    assert_eq!(allowed_dcs(&raw(json!({"v": 1}))), None);
    assert_eq!(
        allowed_dcs(&raw(
            json!({"residency": {"allowed_dcs": ["mum1", "fra1"]}})
        )),
        Some([dc("fra1"), dc("mum1")].into())
    );
    assert_eq!(
        allowed_dcs(&raw(json!({"residency": {"policy": "eu"}}))),
        Some(std::collections::BTreeSet::new()),
        "a block without allowed_dcs allows nothing"
    );
    let e = HomeEntry::decode(
        br#"{"v": 1, "home_dc": "mum1", "residency": {"allowed_dcs": ["mum1"]}}"#,
        5,
    )
    .unwrap();
    assert!(e.residency_allows(&dc("mum1")));
    assert!(!e.residency_allows(&dc("fra1")));
    assert!(HomeEntry::decode(br#"{"v": 2, "home_dc": "mum1"}"#, 5).is_err());
    assert!(HomeEntry::decode(br#"{"v": 1}"#, 5).is_err());
}
