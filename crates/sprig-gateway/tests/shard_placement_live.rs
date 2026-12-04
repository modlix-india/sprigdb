//! S1b: shard units placed on their own (SE1615). On a cluster of four
//! replicated gateways with placement on and
//! `SPRIGDB_ENGINE_SHARD_PLACEMENT=own`, a table splits in two; each new
//! shard gets a descriptor of its own; one shard's replica moves to the node
//! that holds no copy of the tenant's unit (a move of that shard alone);
//! every row reads back the same through every gateway, and new writes land;
//! then the two shards, now on different voters, merge: the merge request
//! first places the second shard with the first (39470 while that runs), then
//! merges, and the merged shard has its own descriptor while the sources'
//! go.
//!
//! ```sh
//! export SPRIGDB_ENGINE_SHARD_PLACEMENT=own SPRIGDB_ENGINE_INSECURE_CLUSTER=true
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test shard_placement_live -- --ignored --nocapture
//! ```
//!
//! `SPRIG_PLACE_ROWS` (default 4,000) sizes the table. Works in the database
//! `nplace_db`, dropped at the start and kept at the end for inspection.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_catalog::units::{self, UnitDescriptor};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: tools/live/stack.sh up 4 with placement on and \
     SPRIGDB_ENGINE_SHARD_PLACEMENT=own, and a tenant";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    gw: BTreeMap<u64, (String, String)>,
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
    let mut gw = BTreeMap::new();
    for n in 1..=4u64 {
        gw.insert(
            n,
            (
                var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
                var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            ),
        );
    }
    Env {
        global,
        dc,
        tenant: var("SPRIG_LIVE_TENANT"),
        user: var("SPRIG_LIVE_USER"),
        password: var("SPRIG_LIVE_PASSWORD"),
        gw,
    }
}

impl Env {
    async fn tenant_id(&self) -> u64 {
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
                && r.body.name == self.tenant
            {
                return r.body.tenant_id;
            }
        }
        panic!("no tenant {} in the directory", self.tenant);
    }

    fn opts(&self, n: u64, db: Option<&str>) -> OptsBuilder {
        let (host, port) = self.gw[&n].0.rsplit_once(':').unwrap();
        OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(&self.user))
            .pass(Some(&self.password))
            .db_name(db)
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
    }

    async fn conn(&self, n: u64, db: Option<&str>) -> Conn {
        Conn::new(self.opts(n, db)).await.unwrap()
    }

    async fn shards(&self, node: u64, action: &str, body: &Value) -> (u16, Value) {
        http_post(
            &self.gw[&node].1,
            &format!("/admin/v1/engine/shards:{action}"),
            body,
        )
        .await
    }
}

async fn http_post(addr: &str, path: &str, body: &Value) -> (u16, Value) {
    let b = body.to_string();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

async fn wait_retired(env: &Env, node: u64, tenant: u64, job: u64) {
    let t0 = Instant::now();
    loop {
        let (_, v) = env.shards(node, "list", &json!({"tenant": tenant})).await;
        let jobs = v["jobs"].as_array().cloned().unwrap_or_default();
        let mine: Vec<&Value> = jobs
            .iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .collect();
        if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(600),
            "job {job} didn't cut over: {v}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Waits until `f` holds for the unit's own descriptor (`None`: it has none).
async fn wait_desc(
    env: &Env,
    tenant: u64,
    unit: u64,
    what: &str,
    f: impl Fn(Option<&UnitDescriptor>) -> bool,
) -> Option<UnitDescriptor> {
    let t0 = Instant::now();
    loop {
        let d = units::read_unit(env.dc.as_ref(), tenant, unit)
            .await
            .unwrap();
        if f(d.as_ref()) {
            return d;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(600),
            "unit {unit}: {what}: {d:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Rows, the sum of ids and of `CRC32(v)`, read through gateway `n`.
async fn checksum(env: &Env, n: u64) -> (u64, u64, u64) {
    let mut c = env.conn(n, Some("nplace_db")).await;
    let mut tries = 0;
    loop {
        let r: mysql_async::Result<Option<(u64, u64, u64)>> = c
            .query_first("SELECT COUNT(*), SUM(id), SUM(CRC32(v)) FROM t")
            .await;
        match r {
            Ok(Some(x)) => return x,
            Ok(None) => panic!("no checksum row"),
            Err(e) => {
                tries += 1;
                assert!(tries < 100, "checksum through gateway {n}: {e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
                if let Ok(nc) = Conn::new(env.opts(n, Some("nplace_db"))).await {
                    c = nc;
                }
            }
        }
    }
}

async fn all_alike(env: &Env, want: (u64, u64, u64), when: &str) {
    for n in 1..=4u64 {
        let got = checksum(env, n).await;
        assert_eq!(got, want, "{when}: through gateway {n}");
    }
    println!("{when}: {want:?} through every gateway");
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 4 with placement on and SPRIGDB_ENGINE_SHARD_PLACEMENT=own"]
async fn shard_units_are_placed_moved_and_merged_on_their_own() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    let td = units::read(env.dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor (placement on)");
    let home = td.home;
    let spare = (1..=4u64)
        .find(|n| !td.voters.contains(n))
        .expect("a node outside the tenant's voters (four gateways)");
    let rows: u64 = std::env::var("SPRIG_PLACE_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4_000);
    println!(
        "tenant {tenant}: voters {:?}, home {home}, spare node {spare}, {rows} rows",
        td.voters
    );

    let mut c = env.conn(1, None).await;
    c.query_drop("DROP DATABASE IF EXISTS nplace_db")
        .await
        .unwrap();
    c.query_drop("CREATE DATABASE nplace_db").await.unwrap();
    c.query_drop(
        "CREATE TABLE nplace_db.t (id BIGINT NOT NULL PRIMARY KEY, k INT NOT NULL, \
         v VARCHAR(64) NOT NULL, KEY k (k))",
    )
    .await
    .unwrap();
    let mut id = 0;
    while id < rows {
        let mut q = String::from("INSERT INTO nplace_db.t (id, k, v) VALUES ");
        let mut n = 0;
        while id < rows && n < 500 {
            if n > 0 {
                q.push(',');
            }
            let _ = write!(q, "({id},{},'v{id}')", id % 97);
            id += 1;
            n += 1;
        }
        c.query_drop(&q).await.unwrap();
    }
    drop(c);
    let want = checksum(&env, 1).await;
    assert_eq!(want.0, rows);

    // 1. The table splits in two; each new shard gets a descriptor of its
    //    own, a copy of the tenant's.
    let (st, v) = env
        .shards(
            home,
            "split",
            &json!({"tenant": tenant, "object": "largest", "ways": 2}),
        )
        .await;
    assert_eq!(st, 200, "split: {v}");
    let job = v["job"].as_u64().unwrap();
    wait_retired(&env, home, tenant, job).await;
    let shards: Vec<u32> = v["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| u32::try_from(t["shard"].as_u64().unwrap()).unwrap())
        .collect();
    let unit_of = |s: u32| sprig_engine::shards::shard_unit(tenant, s).unwrap().0;
    let (a, b) = (shards[0], shards[1]);
    for s in &shards {
        let d = wait_desc(
            &env,
            tenant,
            unit_of(*s),
            "its own descriptor",
            |d: Option<&UnitDescriptor>| d.is_some(),
        )
        .await
        .unwrap();
        let (mut dv, mut tv) = (d.voters.clone(), td.voters.clone());
        dv.sort_unstable();
        tv.sort_unstable();
        assert_eq!(dv, tv, "shard {s} starts on the tenant's voters");
        assert_eq!(d.tenant, tenant);
    }
    all_alike(&env, want, "after the split").await;

    // 2. One replica of shard b moves to the spare node: a move of that
    //    shard alone (the tenant's descriptor and shard a stay).
    let db = units::read_unit(env.dc.as_ref(), tenant, unit_of(b))
        .await
        .unwrap()
        .unwrap();
    let from = db.voters.iter().copied().find(|v| *v != db.home).unwrap();
    let t0 = Instant::now();
    units::start_move_unit(
        env.dc.as_ref(),
        tenant,
        unit_of(b),
        from,
        spare,
        "test: S1b",
    )
    .await
    .unwrap();
    let moved = wait_desc(&env, tenant, unit_of(b), "the move to finish", |d| {
        d.is_some_and(|d| d.moving.is_none() && d.voters.contains(&spare))
    })
    .await
    .unwrap();
    println!(
        "shard {b} moved {from} -> {spare} in {:.1} s: voters {:?}",
        t0.elapsed().as_secs_f64(),
        moved.voters
    );
    assert!(!moved.voters.contains(&from));
    let td2 = units::read(env.dc.as_ref(), tenant).await.unwrap().unwrap();
    assert_eq!(td2.voters, td.voters, "the tenant's own unit didn't move");
    assert!(td2.moving.is_none());
    let da = units::read_unit(env.dc.as_ref(), tenant, unit_of(a))
        .await
        .unwrap()
        .unwrap();
    assert!(!da.voters.contains(&spare), "shard {a} didn't move");
    all_alike(&env, want, "after shard b's move").await;

    // New rows land on both shards (each shard's leader takes its writes).
    let mut c = env.conn(spare, Some("nplace_db")).await;
    let mut q = String::from("INSERT INTO t (id, k, v) VALUES ");
    for i in 0..200 {
        if i > 0 {
            q.push(',');
        }
        let id = rows + i;
        let _ = write!(q, "({id},{},'v{id}')", id % 97);
    }
    c.query_drop(&q).await.unwrap();
    let r: Option<(u64, u64)> = c
        .query_first(format!(
            "SELECT COUNT(*), SUM(id) FROM t WHERE id >= {rows}"
        ))
        .await
        .unwrap();
    assert_eq!(r, Some((200, (rows..rows + 200).sum())));
    drop(c);
    let want = checksum(&env, 1).await;
    assert_eq!(want.0, rows + 200);
    all_alike(&env, want, "after new writes").await;

    // 3. The two shards merge back: b is placed with a first.
    let t0 = Instant::now();
    let mut busy = 0;
    let merged = loop {
        let (st, v) = env
            .shards(home, "merge", &json!({"tenant": tenant, "shards": [a, b]}))
            .await;
        if st == 200 {
            break v;
        }
        busy += 1;
        assert!(
            t0.elapsed() < Duration::from_secs(900),
            "the merge never got through: {st} {v}"
        );
        if busy == 1 {
            println!("merge: first answer {st} {v}");
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    assert!(
        busy > 0,
        "the merge waited for the shards to be placed together"
    );
    let job = merged["job"].as_u64().unwrap();
    wait_retired(&env, home, tenant, job).await;
    let m = u32::try_from(merged["targets"][0]["shard"].as_u64().unwrap()).unwrap();
    println!(
        "merged {a}+{b} -> {m} in {:.1} s ({busy} answers while placing)",
        t0.elapsed().as_secs_f64()
    );
    wait_desc(
        &env,
        tenant,
        unit_of(m),
        "the merged shard's descriptor",
        |d: Option<&UnitDescriptor>| d.is_some(),
    )
    .await;
    for s in [a, b] {
        wait_desc(
            &env,
            tenant,
            unit_of(s),
            "a retired source's descriptor gone",
            |d: Option<&UnitDescriptor>| d.is_none(),
        )
        .await;
    }
    all_alike(&env, want, "after the merge").await;
    println!("S1b live: PASS");
}
