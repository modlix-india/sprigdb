//! The Admin API over `MemStore`: leader checks, refusals with their
//! codes, and the HTTP face (routes, error bodies, bearer tokens).

#![allow(clippy::unwrap_used, clippy::many_single_char_names)]

use std::sync::Arc;

use serde_json::{Value, json};
use sprig_common::SprigCode;
use sprig_common::time::SystemClock;
use sprig_meta::bootstrap::DcRecord;
use sprig_meta::{MemStore, Op, Record, Tier, Txn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

use super::*;
use crate::runtime::Status;

struct Admin {
    svc: Arc<AdminService>,
    status: watch::Sender<Status>,
    dc: MemStore,
}

async fn admin(dc: &str, registered: bool) -> Admin {
    let dcs = MemStore::new(Tier::Dc(DcId::new(dc).unwrap()));
    let global = dcs.with_tier(Tier::Global);
    if registered {
        let rec = Record::new(DcRecord {
            dc_id: DcId::new(dc).unwrap(),
            kind: "full".into(),
            state: "active".into(),
            dc_epoch: 0,
            tags: serde_json::Map::new(),
            global_voter: true,
        });
        global
            .txn(Txn {
                when: vec![],
                then: vec![Op::Put {
                    key: Tier::Global.key(&format!("dcs/{dc}")).unwrap(),
                    value: rec.encode().unwrap(),
                    lease: None,
                }],
                otherwise: vec![],
            })
            .await
            .unwrap();
    }
    let (status, rx) = watch::channel(Status::default());
    let stores = Stores {
        dc: Arc::new(dcs.clone()),
        global: Arc::new(global),
    };
    let svc = Arc::new(AdminService::new(
        stores,
        DcId::new(dc).unwrap(),
        rx,
        Arc::new(SystemClock),
    ));
    Admin {
        svc,
        status,
        dc: dcs,
    }
}

/// Makes the service the DC leader: writes its leader key and hands the
/// key's create revision to the service's status.
async fn make_leader(a: &Admin) {
    let key = a.dc.tier().key("leader").unwrap();
    let r =
        a.dc.txn(Txn {
            when: vec![],
            then: vec![Op::Put {
                key,
                value: b"{}".to_vec(),
                lease: None,
            }],
            otherwise: vec![],
        })
        .await
        .unwrap();
    a.status.send_modify(|s| s.dc_leader = Some(r.revision));
}

fn code(e: &SprigError) -> Option<SprigCode> {
    e.code()
}

#[tokio::test]
async fn dc_calls() {
    let a = admin("adm-d", true).await;
    let r = a
        .svc
        .register_dc(RegisterDcRequest {
            dc: DcId::new("ams1").unwrap(),
            kind: "full".into(),
            tags: serde_json::from_value(json!({"jurisdiction": "EU"})).unwrap(),
            global_voter: false,
        })
        .await
        .unwrap();
    assert!(r.created);
    assert_eq!(r.record.state, "joining");
    let again = a
        .svc
        .register_dc(RegisterDcRequest {
            dc: DcId::new("ams1").unwrap(),
            kind: "full".into(),
            tags: serde_json::Map::new(),
            global_voter: false,
        })
        .await
        .unwrap();
    assert!(!again.created);
    assert_eq!(a.svc.list_dcs().await.unwrap().dcs.len(), 2);
    let me = a.svc.get_dc("adm-d").await.unwrap();
    assert!(me.leader.is_none());
    make_leader(&a).await;
    assert_eq!(
        code(&a.svc.get_dc("fra1").await.unwrap_err()),
        Some(SprigCode::UnknownDc)
    );
    let bad = a
        .svc
        .register_dc(RegisterDcRequest {
            dc: DcId::new("x1").unwrap(),
            kind: "edge".into(),
            tags: serde_json::Map::new(),
            global_voter: false,
        })
        .await
        .unwrap_err();
    assert_eq!(code(&bad), Some(SprigCode::AdminRequestInvalid));
}

/// One HTTP/1.1 exchange with `Connection: close`; the status and the
/// parsed JSON body.
async fn call(addr: std::net::SocketAddr, req: &str) -> (u16, Value) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    let status: u16 = out[9..12].parse().unwrap();
    let body = out.split_once("\r\n\r\n").unwrap().1;
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

fn get(path: &str, token: Option<&str>) -> String {
    let auth = token.map_or(String::new(), |t| format!("authorization: Bearer {t}\r\n"));
    format!("GET {path} HTTP/1.1\r\nhost: x\r\n{auth}connection: close\r\n\r\n")
}

fn post(path: &str, body: &str) -> String {
    format!(
        "POST {path} HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn the_rest_face() {
    let a = admin("adm-e", true).await;
    let stop = sprig_common::CancellationToken::new();
    let l = http::bind("127.0.0.1:0".parse().unwrap(), None)
        .await
        .unwrap();
    let addr = l.local_addr().unwrap();
    let server = tokio::spawn(http::serve(
        l,
        http::router(Arc::clone(&a.svc), None),
        stop.clone(),
    ));
    // The MariaDB cluster routes went in P3 slice 5d.
    for path in [
        "/admin/v1/clusters",
        "/admin/v1/mover/jobs",
        "/admin/v1/nothing",
    ] {
        let (s, v) = call(addr, &get(path, None)).await;
        assert_eq!((s, v["code"].as_u64()), (404, Some(39792)), "{path}");
    }
    let (s, v) = call(addr, &get("/admin/v1/jobs/j-1", None)).await;
    assert_eq!((s, v["code"].as_u64()), (400, Some(39792)));
    assert_eq!(v["trace_id"].as_str().unwrap().len(), 32);
    let (s, v) = call(addr, &post("/admin/v1/jobs/j-1:explode", "")).await;
    assert_eq!((s, v["code"].as_u64()), (400, Some(39792)));
    let (s, v) = call(addr, &post("/admin/v1/dcs", "{\"dc\": 1}")).await;
    assert_eq!((s, v["code"].as_u64()), (400, Some(39792)));
    let body = r#"{"dc":"lon1","tags":{"country":"GB"}}"#;
    let (s, v) = call(addr, &post("/admin/v1/dcs", body)).await;
    assert_eq!((s, v["created"].as_bool()), (200, Some(true)));
    let (s, v) = call(addr, &get("/admin/v1/dcs/lon1", None)).await;
    assert_eq!((s, v["state"].as_str()), (200, Some("joining")));
    stop.cancel();
    server.await.unwrap().unwrap();

    // With a token.
    let stop = sprig_common::CancellationToken::new();
    let l = http::bind("127.0.0.1:0".parse().unwrap(), Some("t0k"))
        .await
        .unwrap();
    let addr = l.local_addr().unwrap();
    let server = tokio::spawn(http::serve(
        l,
        http::router(Arc::clone(&a.svc), Some("t0k".into())),
        stop.clone(),
    ));
    let (s, v) = call(addr, &get("/admin/v1/dcs", None)).await;
    assert_eq!((s, v["code"].as_u64()), (401, Some(39793)));
    let (s, _) = call(addr, &get("/admin/v1/dcs", Some("t0kx"))).await;
    assert_eq!(s, 401);
    let (s, v) = call(addr, &get("/admin/v1/dcs", Some("t0k"))).await;
    assert_eq!((s, v["dcs"].as_array().map(Vec::len)), (200, Some(2)));
    stop.cancel();
    server.await.unwrap().unwrap();

    // A public address needs a token.
    let e = http::bind("0.0.0.0:0".parse().unwrap(), None)
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(SprigCode::ConfigInvalid));
}
