//! Snapshot reads of shards led on other gateways, served by their leaders
//! at the transaction's read timestamp (N2 M12 seam S3, `UnitPeer`,
//! SE1602 to SE1605), on three replicated gateways: a table split four
//! ways with its shard leaders spread (S1a) reads the same rows as before
//! the split, the reads reach the other gateways' `UnitPeer`, and under
//! transfers between rows of different shards every snapshot sums to the
//! bank's total (a commit across shards is seen whole or not at all).
//!
//! ```sh
//! SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on SPRIGDB_ENGINE_SHARD_LEADERS=spread \
//!   SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test snapshot_remote_live -- --ignored --nocapture
//! ```
//!
//! `SPRIG_SNAP_ROWS` (default 2,000) accounts of 100 each;
//! `SPRIG_SNAP_BANK_S` (default 30) seconds of transfers. Gateway n's
//! metrics are read at `127.0.0.1:<SPRIG_LIVE_PORT + 90 + n>/metrics`
//! (default port base 45000). The test works in a database of its own
//! (`nsnap_db`), dropped at the start.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::similar_names,
    clippy::many_single_char_names,
    clippy::format_push_string,
    clippy::type_complexity,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: needs SPRIG_LIVE_ETCD, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, \
     SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW1..3_MYSQL/_HTTP; tools/live/README.md";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn num(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    gw: BTreeMap<u64, (String, String)>,
    base: u64,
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
    for n in 1..=3u64 {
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
        base: num("SPRIG_LIVE_PORT", 45_000),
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

    async fn shards(&self, n: u64, action: &str, body: &Value) -> (u16, Value) {
        http_post(
            &self.gw[&n].1,
            &format!("/admin/v1/engine/shards:{action}"),
            body,
        )
        .await
    }

    /// Who leads each of `units` now, by each gateway's own report.
    async fn leaders(&self, units: &BTreeSet<u64>) -> BTreeMap<u64, u64> {
        let mut out = BTreeMap::new();
        for n in 1..=3u64 {
            let v = http_get(&self.gw[&n].1, "/admin/v1/engine/units").await;
            if let Some(a) = v["units"].as_array() {
                for u in a {
                    if let Some(id) = u["unit"].as_u64()
                        && units.contains(&id)
                        && u["leading"].as_bool() == Some(true)
                    {
                        out.insert(id, n);
                    }
                }
            }
        }
        out
    }

    /// The sum of `metric`'s samples whose labels contain `label` on
    /// gateway `n` (0 when absent).
    async fn metric(&self, n: u64, metric: &str, label: &str) -> f64 {
        let addr = format!("127.0.0.1:{}", self.base + 90 + n);
        let text = http_text(&addr, "/metrics").await;
        text.lines()
            .filter(|l| l.starts_with(metric) && l.contains(label))
            .filter_map(|l| l.rsplit_once(' ').and_then(|(_, v)| v.parse::<f64>().ok()))
            .sum()
    }
}

async fn http_text(addr: &str, path: &str) -> String {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return String::new();
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    text.split_once("\r\n\r\n")
        .map_or_else(String::new, |(_, b)| b.to_owned())
}

async fn http_get(addr: &str, path: &str) -> Value {
    serde_json::from_str(&http_text(addr, path).await).unwrap_or(Value::Null)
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

fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(s) => Some(s.code),
        _ => None,
    }
}

fn retryable(e: &mysql_async::Error) -> bool {
    matches!(code(e), Some(39110 | 1213 | 1205) | None)
}

/// Runs `q` in order until it commits, retrying retryable refusals and
/// reconnecting after a lost session; returns the retries.
async fn run_retrying(c: &mut Conn, opts: &OptsBuilder, q: &[String]) -> u64 {
    let mut retries = 0;
    loop {
        let mut failed = None;
        for s in q {
            if let Err(e) = c.query_drop(s).await {
                failed = Some(e);
                break;
            }
        }
        let Some(e) = failed else {
            return retries;
        };
        retries += 1;
        assert!(retries < 500, "{q:?}: {e}");
        match code(&e) {
            Some(39110 | 1213 | 1205) => {
                let _ = c.query_drop("ROLLBACK").await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Some(39502) | None => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                if let Ok(n) = Conn::new(opts.clone()).await {
                    *c = n;
                }
            }
            Some(_) => panic!("{q:?}: {e}"),
        }
    }
}

/// Every account by a scan, plus the newest ten by a reverse scan, read
/// again while refused as retryable.
async fn all_rows(c: &mut Conn, opts: &OptsBuilder) -> BTreeMap<u64, i64> {
    for attempt in 0..100 {
        let r: mysql_async::Result<Vec<(u64, i64)>> = c.query("SELECT id, bal FROM acct").await;
        match r {
            Ok(v) => {
                let top: Vec<(u64, i64)> = c
                    .query("SELECT id, bal FROM acct ORDER BY id DESC LIMIT 10")
                    .await
                    .unwrap();
                let all: BTreeMap<u64, i64> = v.into_iter().collect();
                let want: Vec<(u64, i64)> =
                    all.iter().rev().take(10).map(|(k, v)| (*k, *v)).collect();
                assert_eq!(top, want, "a reverse scan agrees with the scan");
                return all;
            }
            Err(e) if retryable(&e) && attempt < 99 => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if code(&e).is_none()
                    && let Ok(n) = Conn::new(opts.clone()).await
                {
                    *c = n;
                }
            }
            Err(e) => panic!("reading: {e}"),
        }
    }
    unreachable!()
}

/// `UnitPeer` reads served by the gateways other than `home`.
async fn peer_reads(env: &Env, home: u64) -> f64 {
    let mut s = 0.0;
    for n in (1..=3).filter(|n| *n != home) {
        s += env
            .metric(n, "sprig_unit_peer_reads_total", "outcome=\"rows\"")
            .await;
    }
    s
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, SPRIGDB_ENGINE_SHARD_LEADERS=spread and SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on"]
async fn shards_led_elsewhere_read_at_one_timestamp() {
    let env = Arc::new(env().await);
    let tenant = env.tenant_id().await;
    let desc = sprig_catalog::units::read(env.dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor");
    let home = desc.home;
    let rows = num("SPRIG_SNAP_ROWS", 2_000);
    let bank_s = num("SPRIG_SNAP_BANK_S", 30);
    let report = http_get(&env.gw[&home].1, "/admin/v1/engine/units").await;
    assert_eq!(
        report["shard_leaders"], "spread",
        "start the stack with SPRIGDB_ENGINE_SHARD_LEADERS=spread (S1a)"
    );
    println!(
        "tenant {tenant}, home node {home}, voters {:?}, {rows} accounts",
        desc.voters
    );

    let opts = env.opts(1, Some("nsnap_db"));
    let mut c = Conn::new(env.opts(1, None)).await.unwrap();
    c.query_drop("DROP DATABASE IF EXISTS nsnap_db")
        .await
        .unwrap();
    c.query_drop("CREATE DATABASE nsnap_db").await.unwrap();
    c.query_drop(
        "CREATE TABLE nsnap_db.acct (id BIGINT NOT NULL PRIMARY KEY, bal BIGINT NOT NULL, \
         pad VARCHAR(200) NOT NULL)",
    )
    .await
    .unwrap();
    let mut c = Conn::new(opts.clone()).await.unwrap();
    let mut id = 0;
    while id < rows {
        let mut q = String::from("INSERT INTO acct (id, bal, pad) VALUES ");
        for n in 0..200 {
            if id >= rows {
                break;
            }
            if n > 0 {
                q.push(',');
            }
            q.push_str(&format!("({id},100,'{}')", "p".repeat(100)));
            id += 1;
        }
        run_retrying(&mut c, &opts, &[q]).await;
    }
    let total = rows as i64 * 100;
    // The single-unit read, before the split.
    let before = all_rows(&mut c, &opts).await;
    assert_eq!(before.len() as u64, rows);

    let t0 = Instant::now();
    let v = loop {
        let (st, v) = env
            .shards(
                home,
                "split",
                &json!({"tenant": tenant, "object": "largest", "ways": 4}),
            )
            .await;
        if st == 200 {
            break v;
        }
        assert!(t0.elapsed() < Duration::from_secs(60), "split: {st} {v}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let job = v["job"].as_u64().unwrap();
    let units: BTreeSet<u64> = v["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            sprig_engine::shards::shard_unit(tenant, t["shard"].as_u64().unwrap() as u32)
                .unwrap()
                .0
        })
        .collect();
    loop {
        let (_, l) = env.shards(home, "list", &json!({"tenant": tenant})).await;
        let done = l["jobs"].as_array().is_some_and(|a| {
            a.iter()
                .any(|j| j["job"].as_u64() == Some(job) && j["phase"] == "retired")
        });
        if done {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(600), "job {job}: {l}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let cut = Instant::now();
    let elsewhere = |l: &BTreeMap<u64, u64>| l.values().filter(|n| **n != home).count();
    let mut seen;
    loop {
        seen = env.leaders(&units).await;
        if seen.len() == units.len() && elsewhere(&seen) >= 1 {
            tokio::time::sleep(Duration::from_secs(2)).await;
            if env.leaders(&units).await == seen {
                break;
            }
        }
        assert!(
            cut.elapsed() < Duration::from_secs(90),
            "no shard was led away from the home: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!(
        "split into {} shards; leaders {seen:?} ({} away from the home)",
        units.len(),
        elsewhere(&seen)
    );

    // Reads through the home of shards led elsewhere: the rows of the
    // single-unit read, through the other gateways' UnitPeer.
    let peer0 = peer_reads(&env, home).await;
    let after = all_rows(&mut c, &opts).await;
    assert_eq!(after, before, "the same rows as before the split");
    for i in (0..rows).step_by(37) {
        let one: Option<i64> = c
            .query_first(format!("SELECT bal FROM acct WHERE id = {i}"))
            .await
            .unwrap();
        assert_eq!(one, before.get(&i).copied(), "point read of {i}");
    }
    let peer1 = peer_reads(&env, home).await;
    println!(
        "UnitPeer reads served away from the home: {}",
        peer1 - peer0
    );
    if std::env::var("SPRIGDB_ENGINE_GLOBAL_SNAPSHOT").as_deref() != Ok("off") {
        assert!(peer1 > peer0, "no read reached another gateway's UnitPeer");
    }

    // Transfers between accounts (mostly in two shards) while readers sum
    // the bank in one snapshot on every gateway.
    let stop = Arc::new(AtomicBool::new(false));
    let snapshots = Arc::new(AtomicU64::new(0));
    let refused = Arc::new(AtomicU64::new(0));
    let mut readers = Vec::new();
    for n in 1..=3u64 {
        let env = Arc::clone(&env);
        let stop = Arc::clone(&stop);
        let snapshots = Arc::clone(&snapshots);
        let refused = Arc::clone(&refused);
        readers.push(tokio::spawn(async move {
            let opts = env.opts(n, Some("nsnap_db"));
            let mut c = Conn::new(opts.clone()).await.unwrap();
            while !stop.load(Ordering::Relaxed) {
                let r: mysql_async::Result<(Option<i64>, Option<u64>, Vec<(u64, i64)>, Vec<(u64, i64)>)> =
                    async {
                        c.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
                            .await?;
                        let s1: Option<i64> = c.query_first("SELECT SUM(bal) FROM acct").await?;
                        let cnt: Option<u64> = c.query_first("SELECT COUNT(*) FROM acct").await?;
                        let a: Vec<(u64, i64)> = c.query("SELECT id, bal FROM acct").await?;
                        let b: Vec<(u64, i64)> =
                            c.query("SELECT id, bal FROM acct ORDER BY id").await?;
                        c.query_drop("COMMIT").await?;
                        Ok((s1, cnt, a, b))
                    }
                    .await;
                match r {
                    Ok((s1, cnt, a, b)) => {
                        let s2: i64 = a.iter().map(|(_, x)| *x).sum();
                        let s3: i64 = b.iter().map(|(_, x)| *x).sum();
                        let mut am: Vec<(u64, i64)> = a.clone();
                        am.sort_unstable();
                        let diff: Vec<_> = am
                            .iter()
                            .zip(b.iter())
                            .filter(|(x, y)| x != y)
                            .take(10)
                            .collect();
                        assert!(
                            s1 == Some(total) && s2 == total && s3 == total && cnt == Some(rows),
                            "gateway {n}: a snapshot: SUM {s1:?}, rows {s2} then {s3}, COUNT {cnt:?} \
                             (want {total} / {rows}); rows that changed inside the snapshot: {diff:?}"
                        );
                        snapshots.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) if retryable(&e) => {
                        refused.fetch_add(1, Ordering::Relaxed);
                        let _ = c.query_drop("ROLLBACK").await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        if code(&e).is_none()
                            && let Ok(x) = Conn::new(opts.clone()).await
                        {
                            c = x;
                        }
                    }
                    Err(e) => panic!("gateway {n}: {e}"),
                }
            }
        }));
    }
    let mut w = Conn::new(opts.clone()).await.unwrap();
    let (mut ops, mut retries) = (0u64, 0u64);
    let t1 = Instant::now();
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    while t1.elapsed() < Duration::from_secs(bank_s) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let a = x % rows;
        let b = (x >> 20) % rows;
        if a == b {
            continue;
        }
        let amt = 1 + (x >> 40) % 10;
        retries += run_retrying(
            &mut w,
            &opts,
            &[
                "BEGIN".into(),
                format!("UPDATE acct SET bal = bal - {amt} WHERE id = {a}"),
                format!("UPDATE acct SET bal = bal + {amt} WHERE id = {b}"),
                "COMMIT".into(),
            ],
        )
        .await;
        ops += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.await.unwrap();
    }
    let n = snapshots.load(Ordering::Relaxed);
    println!(
        "bank: {ops} transfers in {:.1} s ({retries} retries); {n} snapshots summed to {total} \
         ({} refused as retryable and read again)",
        t1.elapsed().as_secs_f64(),
        refused.load(Ordering::Relaxed)
    );
    assert!(n > 0, "no snapshot completed");
    let end = all_rows(&mut c, &opts).await;
    assert_eq!(
        end.values().sum::<i64>(),
        total,
        "the bank's total after the transfers"
    );
    let peer2 = peer_reads(&env, home).await;
    println!(
        "UnitPeer reads served away from the home during the bank phase: {}; leaders now {:?}",
        peer2 - peer1,
        env.leaders(&units).await
    );
}
