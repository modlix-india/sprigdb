//! Command parsing, golden output, and the client against an in-process
//! Admin API over `MemStore`.
//!
//! Golden files live in `crates/sprigctl/tests/golden/`. After an intended
//! change to the output, rewrite them with
//! `SPRIG_UPDATE_GOLDEN=1 cargo test -p sprigctl` and review the diff.

#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::path::PathBuf;
use std::sync::Arc;

use sprig_common::ids::{ClusterId, DcId};
use sprig_common::time::SystemClock;
use sprig_controller::admin::{AdminService, http};
use sprig_controller::dc::{DcView, LeaderView};
use sprig_controller::runtime::{Status, Stores};
use sprig_meta::bootstrap::DcRecord;
use sprig_meta::{MemStore, Tier};

use super::*;

#[test]
fn every_command_parses() {
    cli().debug_assert();
    for &(group, _, subs) in GROUPS {
        for &sub in subs {
            let m = cli()
                .try_get_matches_from(["sprigctl", "-o", "json", group, sub, "x", "--flag"])
                .unwrap();
            let (g, s) = m.subcommand().unwrap();
            assert_eq!((g, s.subcommand_name()), (group, Some(sub)));
        }
    }
    let scoped =
        cli().try_get_matches_from(["sprigctl", "config", "get", "--scope", "dc:mum1", "x"]);
    assert!(scoped.is_ok());
    assert!(cli().try_get_matches_from(["sprigctl", "nope"]).is_err());
}

#[test]
fn dc_commands_parse() {
    let m = cli()
        .try_get_matches_from([
            "sprigctl",
            "--endpoint",
            "http://127.0.0.1:7480",
            "dc",
            "register",
            "ams1",
            "--tags",
            "jurisdiction=EU,country=NL",
            "--tags",
            "tier=gold",
            "--global-voter",
        ])
        .unwrap();
    let (_, dc) = m.subcommand().unwrap();
    let (cmd, sub) = dc.subcommand().unwrap();
    assert_eq!(cmd, "register");
    assert_eq!(sub.get_one::<String>("id").unwrap(), "ams1");
    assert_eq!(sub.get_many::<String>("tags").unwrap().count(), 3);
    assert!(sub.get_flag("global-voter"));
    for args in [&["dc", "list"][..], &["dc", "show", "ams1"]] {
        let mut full = vec!["sprigctl"];
        full.extend_from_slice(args);
        assert!(cli().try_get_matches_from(full).is_ok(), "{args:?}");
    }
    assert!(
        cli()
            .try_get_matches_from(["sprigctl", "dc", "show"])
            .is_err()
    );
    assert!(
        cli()
            .try_get_matches_from(["sprigctl", "dc", "register", "x", "--kind", "edge"])
            .is_err()
    );
}

fn golden(name: &str, got: &str) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    if std::env::var_os("SPRIG_UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, got).unwrap();
        return;
    }
    let want = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{}: {e}; run with SPRIG_UPDATE_GOLDEN=1", path.display()));
    assert_eq!(got, want, "{name} differs from its golden file");
}

#[test]
fn golden_dc_output() {
    let dcs = vec![
        DcRecord {
            dc_id: DcId::new("dc-a").unwrap(),
            kind: "full".into(),
            state: "active".into(),
            dc_epoch: 0,
            tags: serde_json::Map::new(),
            global_voter: true,
        },
        DcRecord {
            dc_id: DcId::new("ams1").unwrap(),
            kind: "witness".into(),
            state: "joining".into(),
            dc_epoch: 0,
            tags: sprig_controller::dc::parse_tags(["jurisdiction=EU", "country=NL"]).unwrap(),
            global_voter: false,
        },
    ];
    golden("dc-list.txt", &render::dc_list(&dcs));
    golden(
        "dc-show.txt",
        &render::dc_show(&DcView {
            record: dcs[0].clone(),
            mod_revision: 7,
            leader: Some(LeaderView {
                holder: "ctl-a".into(),
                build: "0.0.1".into(),
                token: 12,
            }),
        }),
    );
}

// --- HTTPS (Admin API over TLS) ---------------------------------------------

#[tokio::test]
async fn the_client_over_https_with_the_deployment_ca() {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    let dir = std::env::temp_dir().join(format!("sprigctl-https-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut cap = CertificateParams::new(Vec::<String>::new()).unwrap();
    cap.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let cak = KeyPair::generate().unwrap();
    let ca_cert = cap.self_signed(&cak).unwrap();
    let issuer = Issuer::new(cap, cak);
    let lk = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&lk, &issuer)
        .unwrap();
    let (ca, cert, key) = (dir.join("ca.pem"), dir.join("c.pem"), dir.join("k.pem"));
    std::fs::write(&ca, ca_cert.pem()).unwrap();
    std::fs::write(&cert, leaf.pem()).unwrap();
    std::fs::write(&key, lk.serialize_pem()).unwrap();

    let tls = sprig_common::https::server_config(&cert, &key, None).unwrap();
    let l = http::bind("127.0.0.1:0".parse().unwrap(), Some("tok"))
        .await
        .unwrap();
    let port = l.local_addr().unwrap().port();
    let stop = sprig_common::CancellationToken::new();
    let app = axum::Router::new().route(
        "/admin/v1/ping",
        axum::routing::get(|h: axum::http::HeaderMap| async move {
            serde_json::json!({
                "auth": h.get("authorization").and_then(|v| v.to_str().ok()),
            })
            .to_string()
        }),
    );
    let server = tokio::spawn(http::serve_tls(l, app, Some(tls), stop.clone()));
    let endpoint = format!("https://localhost:{port}");

    // Without --ca-file: refused before any call.
    let e = AdminClient::new(&endpoint, None).unwrap_err();
    assert!(e.to_string().contains("--ca-file"), "{e}");
    // With it: the call goes through, the token with it.
    let files = client::TlsFiles {
        ca_file: Some(ca.clone()),
        client: None,
    };
    let c = AdminClient::with_tls(&endpoint, Some("tok".into()), &files).unwrap();
    let v: serde_json::Value = c.get("/admin/v1/ping").await.unwrap();
    assert_eq!(v["auth"], "Bearer tok");
    // Plain HTTP to the HTTPS port fails.
    let plain = AdminClient::new(&format!("http://127.0.0.1:{port}"), None).unwrap();
    assert!(
        plain
            .get::<serde_json::Value>("/admin/v1/ping")
            .await
            .is_err()
    );
    // A CA that didn't sign the certificate: refused.
    let other = KeyPair::generate().unwrap();
    let mut op = CertificateParams::new(Vec::<String>::new()).unwrap();
    op.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let other_ca = dir.join("other.pem");
    std::fs::write(&other_ca, op.self_signed(&other).unwrap().pem()).unwrap();
    let bad = AdminClient::with_tls(
        &endpoint,
        None,
        &client::TlsFiles {
            ca_file: Some(other_ca),
            client: None,
        },
    )
    .unwrap();
    let e = bad
        .get::<serde_json::Value>("/admin/v1/ping")
        .await
        .unwrap_err();
    assert!(e.to_string().contains("TLS"), "{e}");
    stop.cancel();
    server.await.unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

// --- The client against an in-process Admin API ----------------------------

#[tokio::test]
async fn the_client_against_the_admin_api() {
    let store = MemStore::new(Tier::Dc(DcId::new("ctl-t").unwrap()));
    let global = store.with_tier(Tier::Global);
    let dc = DcId::new("ctl-t").unwrap();
    let (_status, rx) = tokio::sync::watch::channel(Status::default());
    let svc = Arc::new(AdminService::new(
        Stores {
            dc: Arc::new(store.clone()),
            global: Arc::new(global.clone()),
        },
        dc,
        rx,
        Arc::new(SystemClock),
    ));
    let l = http::bind("127.0.0.1:0".parse().unwrap(), Some("tok"))
        .await
        .unwrap();
    let addr = l.local_addr().unwrap();
    let stop = sprig_common::CancellationToken::new();
    let server = tokio::spawn(http::serve(
        l,
        http::router(svc, Some("tok".into())),
        stop.clone(),
    ));
    let endpoint = format!("http://{addr}");
    let c = AdminClient::new(&endpoint, Some("tok".into())).unwrap();

    let r: RegisterDcResponse = c
        .post(
            "/admin/v1/dcs",
            &RegisterDcRequest {
                dc: DcId::new("ctl-t").unwrap(),
                kind: "full".into(),
                tags: serde_json::Map::new(),
                global_voter: false,
            },
        )
        .await
        .unwrap();
    assert!(r.created);
    let l: ListDcsResponse = c.get("/admin/v1/dcs").await.unwrap();
    assert_eq!(render::dc_list(&l.dcs).lines().count(), 2);
    let v: GetDcResponse = c.get("/admin/v1/dcs/ctl-t").await.unwrap();
    assert!(render::dc_show(&v).contains("leader:        none"));
    // The MariaDB cluster routes went in P3 slice 5d (`sprigctl cluster`
    // in slice 16).
    let e = c
        .get::<ListDcsResponse>("/admin/v1/clusters")
        .await
        .unwrap_err();
    assert!(matches!(&e, CallError::Api(b) if b.code == 39792), "{e}");

    let anon = AdminClient::new(&endpoint, None).unwrap();
    let e = anon
        .get::<ListDcsResponse>("/admin/v1/dcs")
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .starts_with("39793 ER_SPRIG_ADMIN_UNAUTHENTICATED"),
        "{e}"
    );
    assert!(AdminClient::new("https://127.0.0.1:8443", None).is_err());
    assert!(AdminClient::new("127.0.0.1:7480", None).is_err());
    stop.cancel();
    server.await.unwrap().unwrap();
    let down = AdminClient::new(&endpoint, None).unwrap();
    assert!(matches!(
        down.get::<ListDcsResponse>("/admin/v1/dcs")
            .await
            .unwrap_err(),
        CallError::Transport(_)
    ));
}

// --- Tenants ---------------------------------------------------------------

#[test]
fn tenant_commands_parse() {
    let m = cli()
        .try_get_matches_from([
            "sprigctl",
            "tenant",
            "create",
            "pune",
            "--under",
            "acme",
            "--cluster",
            "mum1-c7",
        ])
        .unwrap();
    let (_, t) = m.subcommand().unwrap();
    let (cmd, sub) = t.subcommand().unwrap();
    assert_eq!(cmd, "create");
    assert_eq!(sub.get_one::<String>("name").unwrap(), "pune");
    assert_eq!(sub.get_one::<String>("under").unwrap(), "acme");
    assert_eq!(sub.get_one::<String>("cluster").unwrap(), "mum1-c7");
    for args in [
        &["tenant", "list"][..],
        &["tenant", "show", "pune"],
        &["--yes", "tenant", "delete", "pune"],
    ] {
        let mut full = vec!["sprigctl"];
        full.extend_from_slice(args);
        assert!(cli().try_get_matches_from(full).is_ok(), "{args:?}");
    }
    for bad in [
        &["tenant", "create"][..],
        &["tenant", "show"],
        &["tenant", "delete"],
    ] {
        let mut full = vec!["sprigctl"];
        full.extend_from_slice(bad);
        assert!(cli().try_get_matches_from(full).is_err(), "{bad:?}");
    }
    // `tenant move`, `traffic`, `failover` and `standby` went with the DC
    // moves and the tenant DC failover (P3 slice 13).
    for gone in [
        &["tenant", "move", "acme", "--to", "fra1"][..],
        &["tenant", "traffic", "acme"],
        &["tenant", "failover", "acme", "--to", "ams1"],
        &[
            "tenant",
            "standby",
            "acme",
            "--dc",
            "ams1",
            "--cluster",
            "ams1-c1",
        ],
    ] {
        let mut full = vec!["sprigctl"];
        full.extend_from_slice(gone);
        assert!(cli().try_get_matches_from(full).is_err(), "{gone:?}");
    }
}

fn tenant_view(id: u64, name: &str, parent: Option<&str>) -> TenantView {
    TenantView {
        tenant_id: sprig_common::ids::TenantId(id),
        name: name.into(),
        state: "active".into(),
        home_dc: DcId::new("mum1").unwrap(),
        parent_tenant_id: u64::from(parent.is_some()),
        parent: parent.map(Into::into),
        path: if parent.is_some() {
            format!("/1/{id}/")
        } else {
            format!("/{id}/")
        },
        depth: u32::from(parent.is_some()),
        child_count: 0,
        catalog_version: 4,
        auth_version: 0,
        settings_version: 3,
        cluster: Some(ClusterId::new("mum1-c1").unwrap()),
        suspended: false,
        suspended_reason: None,
        ancestry: parent.into_iter().map(Into::into).collect(),
        created_at: "2026-11-08T09:00:00Z".into(),
        mod_revision: 9,
    }
}

#[test]
fn tenant_output() {
    let list = render::tenant_list(&[
        tenant_view(1, "acme", None),
        tenant_view(2, "pune", Some("acme")),
    ]);
    let lines: Vec<&str> = list.lines().collect();
    assert_eq!(lines.len(), 3);
    assert!(
        lines[0].starts_with("ID  NAME  STATE   PARENT  HOME"),
        "{list}"
    );
    assert!(lines[2].contains("pune  active  acme    mum1"), "{list}");
    assert!(lines[2].ends_with("4/3"), "{list}");
    let show = render::tenant_show(&tenant_view(2, "pune", Some("acme")));
    for want in [
        "tenant:            pune (2)",
        "ancestry:          acme",
        "catalog cluster:   mum1-c1",
        "settings version:  3",
    ] {
        assert!(show.contains(want), "{want}: {show}");
    }
    assert!(render::tenant_show(&tenant_view(1, "acme", None)).contains("- (a root tenant)"));
}

/// Answers tenant calls from memory, for the HTTP face.
struct FakeTenants;

#[async_trait::async_trait]
impl sprig_controller::tenants::TenantAdmin for FakeTenants {
    async fn create(
        &self,
        req: CreateTenantRequest,
        guard: Vec<sprig_meta::Cmp>,
    ) -> sprig_common::Result<CreateTenantResponse> {
        assert_eq!(guard.len(), 1, "the leader's guard");
        Ok(CreateTenantResponse {
            created: true,
            tenant: tenant_view(2, &req.name, req.parent.as_deref()),
            placement: Some(
                if req.cluster.is_some() {
                    "requested"
                } else {
                    "fewest_tenants"
                }
                .into(),
            ),
        })
    }
    async fn list(&self) -> sprig_common::Result<ListTenantsResponse> {
        Ok(ListTenantsResponse {
            tenants: vec![tenant_view(1, "acme", None)],
        })
    }
    async fn show(&self, name: &str) -> sprig_common::Result<TenantView> {
        if name == "acme" {
            Ok(tenant_view(1, "acme", None))
        } else {
            Err(sprig_common::SprigError::new(
                sprig_common::SprigCode::TenantNotReady,
                format!("no tenant named {name:?}"),
            ))
        }
    }
    async fn delete(
        &self,
        name: &str,
        _: Vec<sprig_meta::Cmp>,
    ) -> sprig_common::Result<TenantView> {
        let mut v = tenant_view(1, name, None);
        v.state = "deleting".into();
        Ok(v)
    }
}

#[tokio::test]
async fn tenant_calls_over_the_admin_api() {
    let store = MemStore::new(Tier::Dc(DcId::new("ctl-t").unwrap()));
    let global = store.with_tier(Tier::Global);
    let dc = DcId::new("ctl-t").unwrap();
    let (status_tx, rx) = tokio::sync::watch::channel(Status::default());
    let stores = Stores {
        dc: Arc::new(store.clone()),
        global: Arc::new(global.clone()),
    };
    let bare = Arc::new(AdminService::new(
        stores.clone(),
        dc.clone(),
        rx.clone(),
        Arc::new(SystemClock),
    ));
    let svc = Arc::new(
        AdminService::new(stores, dc, rx, Arc::new(SystemClock))
            .with_tenants(Arc::new(FakeTenants)),
    );
    let mut ends = Vec::new();
    let stop = sprig_common::CancellationToken::new();
    for s in [svc, bare] {
        let l = http::bind("127.0.0.1:0".parse().unwrap(), None)
            .await
            .unwrap();
        ends.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(http::serve(l, http::router(s, None), stop.clone()));
    }
    let c = AdminClient::new(&ends[0], None).unwrap();
    let req = CreateTenantRequest {
        name: "pune".into(),
        parent: Some("acme".into()),
        cluster: None,
    };
    // Off the leader: refused.
    let e = c
        .post::<_, CreateTenantResponse>("/admin/v1/tenants", &req)
        .await
        .unwrap_err();
    assert!(e.to_string().starts_with("39504"), "{e}");
    // As the leader.
    status_tx.send_modify(|s| s.dc_leader = Some(1));
    let r: CreateTenantResponse = c.post("/admin/v1/tenants", &req).await.unwrap();
    assert!(r.created);
    assert_eq!(r.tenant.parent.as_deref(), Some("acme"));
    assert_eq!(r.placement.as_deref(), Some("fewest_tenants"));
    let l: ListTenantsResponse = c.get("/admin/v1/tenants").await.unwrap();
    assert_eq!(l.tenants[0].name, "acme");
    let v: TenantView = c.get("/admin/v1/tenants/acme").await.unwrap();
    assert_eq!(v.tenant_id.0, 1);
    let e = c
        .get::<TenantView>("/admin/v1/tenants/nobody")
        .await
        .unwrap_err();
    assert!(matches!(&e, CallError::Api(b) if b.code == 39072), "{e}");
    let d: TenantView = c.delete("/admin/v1/tenants/acme").await.unwrap();
    assert_eq!(d.state, "deleting");
    // A controller without tenant management says so.
    let e = AdminClient::new(&ends[1], None)
        .unwrap()
        .get::<ListTenantsResponse>("/admin/v1/tenants")
        .await
        .unwrap_err();
    assert!(e.to_string().contains("doesn't manage tenants"), "{e}");
    stop.cancel();
}

// --- Settings --------------------------------------------------------------

mod settings_cli;
