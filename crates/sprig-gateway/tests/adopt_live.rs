//! Live: tenant units made while placement was off are adopted once it is
//! on (SE1618). Two phases on one three-gateway stack, run by
//! `target/delegate/n2-m13/tree/m13/adopt.sh` (or by hand):
//!
//! 1. `adopt_1_load`, with `SPRIG_LIVE_PLACEMENT` unset (every node holds
//!    every unit): two tenants each get a table with rows; neither has a
//!    unit descriptor. Their checksums go to `$SPRIG_LIVE_STATE/adopt-<tenant>`.
//! 2. The stack restarts on the same engine directories with placement on.
//! 3. `adopt_2_check`: each tenant's own unit gets a descriptor naming the
//!    three nodes as voters, generation 0 (nothing moved), homed on one of
//!    them; every row reads the same through every gateway; new writes go
//!    through and read back everywhere.
//!
//! The second tenant comes from `SPRIG_ADOPT2_TENANT`, `SPRIG_ADOPT2_USER`,
//! `SPRIG_ADOPT2_PASSWORD`. Works in the database `adopt_db`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};

const NODES: u64 = 3;
const ROWS: u64 = 2_000;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| {
        panic!("{k} is not set (live: tools/live/stack.sh up 3 and two tenants; see m13/adopt.sh)")
    })
}

struct Tenant {
    name: String,
    user: String,
    password: String,
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenants: Vec<Tenant>,
    mysql: BTreeMap<u64, String>,
    state: String,
}

async fn env() -> Env {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let mysql = (1..=NODES)
        .map(|n| (n, var(&format!("SPRIG_LIVE_GW{n}_MYSQL"))))
        .collect();
    let tenants = ["SPRIG_LIVE", "SPRIG_ADOPT2"]
        .into_iter()
        .map(|p| Tenant {
            name: var(&format!("{p}_TENANT")),
            user: var(&format!("{p}_USER")),
            password: var(&format!("{p}_PASSWORD")),
        })
        .collect();
    Env {
        global,
        dc,
        tenants,
        mysql,
        state: var("SPRIG_LIVE_STATE"),
    }
}

impl Env {
    async fn tenant_id(&self, name: &str) -> u64 {
        let prefix = self.global.tier().key("tenants/").unwrap();
        let page = self
            .global
            .list(
                &prefix,
                sprig_meta::ListOpts {
                    limit: 10_000,
                    ..sprig_meta::ListOpts::default()
                },
            )
            .await
            .unwrap();
        for kv in page.kvs {
            if let Ok(r) =
                sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
                && r.body.name == name
            {
                return r.body.tenant_id;
            }
        }
        panic!("no tenant {name} in the directory");
    }

    fn opts(&self, t: &Tenant, n: u64, db: Option<&str>) -> OptsBuilder {
        let (host, port) = self.mysql[&n].rsplit_once(':').unwrap();
        OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(&t.user))
            .pass(Some(&t.password))
            .db_name(db)
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
    }

    /// A query's first row through gateway `n`, retried for up to 60 s
    /// (a node that just restarted may still be electing leaders).
    async fn first(&self, t: &Tenant, n: u64, sql: &str) -> (u64, u64, u64) {
        let t0 = Instant::now();
        loop {
            let r = match Conn::new(self.opts(t, n, Some("adopt_db"))).await {
                Ok(mut c) => c.query_first::<(u64, u64, u64), _>(sql).await,
                Err(e) => Err(e),
            };
            match r {
                Ok(Some(x)) => return x,
                Ok(None) => panic!("{}: no row for {sql}", t.name),
                Err(e) => {
                    assert!(
                        t0.elapsed() < Duration::from_secs(60),
                        "{} through gateway {n}: {e}",
                        t.name
                    );
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    }

    async fn checksum(&self, t: &Tenant, n: u64) -> (u64, u64, u64) {
        self.first(t, n, "SELECT COUNT(*), SUM(id), SUM(CRC32(v)) FROM t")
            .await
    }

    fn saved(&self, t: &Tenant) -> String {
        format!("{}/adopt-{}", self.state, t.name)
    }
}

fn values(from: u64, to: u64) -> String {
    let mut q = String::from("INSERT INTO t (id, k, v) VALUES ");
    for id in from..to {
        if id > from {
            q.push(',');
        }
        let _ = write!(q, "({id},{},'v{id}')", id % 97);
    }
    q
}

#[tokio::test]
#[ignore = "live: phase 1 of m13/adopt.sh (3 gateways, placement off, two tenants)"]
async fn adopt_1_load() {
    let env = env().await;
    for t in &env.tenants {
        let id = env.tenant_id(&t.name).await;
        let mut c = Conn::new(env.opts(t, 1, None)).await.unwrap();
        c.query_drop("DROP DATABASE IF EXISTS adopt_db")
            .await
            .unwrap();
        c.query_drop("CREATE DATABASE adopt_db").await.unwrap();
        c.query_drop(
            "CREATE TABLE adopt_db.t (id BIGINT PRIMARY KEY, k INT NOT NULL, v VARCHAR(40) NOT NULL)",
        )
        .await
        .unwrap();
        c.query_drop("USE adopt_db").await.unwrap();
        let mut from = 0;
        while from < ROWS {
            let to = (from + 500).min(ROWS);
            c.query_drop(values(from, to)).await.unwrap();
            from = to;
        }
        let want = env.checksum(t, 1).await;
        assert_eq!(want.0, ROWS);
        for n in 2..=NODES {
            assert_eq!(
                env.checksum(t, n).await,
                want,
                "{} through gateway {n}",
                t.name
            );
        }
        let d = units::read_unit(env.dc.as_ref(), id, id).await.unwrap();
        assert!(
            d.is_none(),
            "{}: placement is off, yet a descriptor: {d:?}",
            t.name
        );
        std::fs::write(env.saved(t), format!("{} {} {}", want.0, want.1, want.2)).unwrap();
        println!(
            "adopt load: tenant {} ({id}): {want:?}, no descriptor",
            t.name
        );
    }
}

#[tokio::test]
#[ignore = "live: phase 3 of m13/adopt.sh (the same stack restarted with placement on)"]
async fn adopt_2_check() {
    let env = env().await;
    for t in &env.tenants {
        let id = env.tenant_id(&t.name).await;
        let t0 = Instant::now();
        let d = loop {
            if let Some(d) = units::read_unit(env.dc.as_ref(), id, id).await.unwrap() {
                break d;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(120),
                "{}: no descriptor 120 s after the restart",
                t.name
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        println!(
            "adopt check: tenant {} ({id}): descriptor after {:?}: voters {:?}, learners {:?}, home {}, generation {}",
            t.name,
            t0.elapsed(),
            d.voters,
            d.learners,
            d.home,
            d.generation
        );
        assert_eq!(
            d.voters.len(),
            3,
            "{}: every node held the unit: {d:?}",
            t.name
        );
        assert!(
            d.voters.contains(&d.home),
            "{}: home among the voters: {d:?}",
            t.name
        );
        assert_eq!(d.generation, 0, "{}: adopted where it was: {d:?}", t.name);
        assert!(d.moving.is_none(), "{}: nothing moves: {d:?}", t.name);

        let saved = std::fs::read_to_string(env.saved(t)).unwrap();
        let w: Vec<u64> = saved.split(' ').map(|x| x.parse().unwrap()).collect();
        let want = (w[0], w[1], w[2]);
        for n in 1..=NODES {
            assert_eq!(
                env.checksum(t, n).await,
                want,
                "{} through gateway {n}",
                t.name
            );
        }
        // Writes after adoption, through each gateway, read back everywhere.
        for n in 1..=NODES {
            let from = ROWS + (n - 1) * 100;
            let mut c = Conn::new(env.opts(t, n, Some("adopt_db"))).await.unwrap();
            c.query_drop(values(from, from + 100)).await.unwrap();
        }
        let after = env.checksum(t, 1).await;
        assert_eq!(after.0, ROWS + NODES * 100, "{}", t.name);
        for n in 2..=NODES {
            assert_eq!(
                env.checksum(t, n).await,
                after,
                "{} after writes, gateway {n}",
                t.name
            );
        }
        // Still the same descriptor: adoption wrote it once.
        let again = units::read_unit(env.dc.as_ref(), id, id).await.unwrap();
        assert_eq!(
            again.as_ref(),
            Some(&d),
            "{}: the descriptor changed",
            t.name
        );
        println!(
            "adopt check: tenant {}: {want:?} read through every gateway, writes after: {after:?}",
            t.name
        );
    }
}
