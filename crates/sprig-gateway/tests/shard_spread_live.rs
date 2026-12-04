//! Shard leaders spread over the tenant's voters (SE1600,
//! `SPRIGDB_ENGINE_SHARD_LEADERS=spread`), on a cluster of three replicated
//! gateways: a table split four ways ends with its shards led on at least
//! two gateways; reads through the tenant's home stay exact while the
//! shards are led elsewhere; one-shard and two-shard writes still commit
//! (a write pulls its shards' leadership to the home, SE142 / SE1600, and
//! is retried), and the leadership moves are counted; once the writes stop
//! the shards spread again after their hold.
//!
//! ```sh
//! SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIG_LIVE_PLACEMENT=on \
//!   SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test shard_spread_live -- --ignored --nocapture
//! ```
//!
//! `SPRIG_SPREAD_ROWS` (default 4,000) rows; `SPRIG_SPREAD_WRITE_S`
//! (default 30) seconds of each write phase; `SPRIG_SPREAD_RECOVER_S`
//! (default 240) seconds the shards may take to spread again after the
//! writes (the hold doubles up to 160 s under repeated pulls). The test
//! works in a database of its own (`nspread_db`), dropped at the start.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::many_single_char_names,
    clippy::similar_names,
    clippy::format_push_string,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

    /// `POST /admin/v1/engine/shards:<action>` on node `n`.
    async fn shards(&self, n: u64, action: &str, body: &Value) -> (u16, Value) {
        http_post(
            &self.gw[&n].1,
            &format!("/admin/v1/engine/shards:{action}"),
            body,
        )
        .await
    }

    /// Who leads each of `units` now, by each gateway's own report of the
    /// units it leads; and gateway 1's report (mode, losses).
    async fn leaders(&self, units: &BTreeSet<u64>) -> (BTreeMap<u64, u64>, Vec<Value>) {
        let mut out = BTreeMap::new();
        let mut reports = Vec::new();
        for n in 1..=3u64 {
            let v = http_get(&self.gw[&n].1, "/admin/v1/engine/units").await;
            if let Some(a) = v["units"].as_array() {
                for u in a {
                    let term = u["term"].as_u64().unwrap_or(0);
                    if let Some(id) = u["unit"].as_u64()
                        && units.contains(&id)
                        && u["leading"].as_bool() == Some(true)
                        && out.get(&id).is_none_or(|(t, _)| *t < term)
                    {
                        out.insert(id, (term, n));
                    }
                }
            }
            reports.push(v);
        }
        (out.into_iter().map(|(u, (_, n))| (u, n)).collect(), reports)
    }

    /// Each of `units`' highest Raft term any gateway reports: every
    /// leadership change (a transfer or an election) is a new term.
    async fn terms(&self, units: &BTreeSet<u64>) -> BTreeMap<u64, u64> {
        let mut out: BTreeMap<u64, u64> = BTreeMap::new();
        for n in 1..=3u64 {
            let v = http_get(&self.gw[&n].1, "/admin/v1/engine/units").await;
            for u in v["units"].as_array().into_iter().flatten() {
                if let (Some(id), Some(t)) = (u["unit"].as_u64(), u["term"].as_u64())
                    && units.contains(&id)
                {
                    let e = out.entry(id).or_default();
                    *e = (*e).max(t);
                }
            }
        }
        out
    }
}

async fn http_get(addr: &str, path: &str) -> Value {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8_lossy(&out);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(body).unwrap_or(Value::Null)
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(s) => Some(s.code),
        _ => None,
    }
}

/// Runs `q` (statements separated by `;`, run in order) until it commits,
/// retrying retryable refusals (39110, 1213, 1205) and reconnecting after a
/// closed session; returns the retries.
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

/// Counts leadership moves of `units` while `stop` is false, sampling every
/// 250 ms: per unit, how many times its leader changed.
fn watch_moves(
    env: Arc<Env>,
    units: BTreeSet<u64>,
    stop: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<BTreeMap<u64, u64>> {
    tokio::spawn(async move {
        let mut last: BTreeMap<u64, u64> = BTreeMap::new();
        let mut moves: BTreeMap<u64, u64> = units.iter().map(|u| (*u, 0)).collect();
        while !stop.load(Ordering::Relaxed) {
            let (now, _) = env.leaders(&units).await;
            for (u, n) in &now {
                if let Some(prev) = last.insert(*u, *n)
                    && prev != *n
                {
                    *moves.entry(*u).or_default() += 1;
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        moves
    })
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on and SPRIGDB_ENGINE_SHARD_LEADERS=spread"]
async fn shard_leaders_spread_and_reads_and_writes_stay_correct() {
    let env = Arc::new(env().await);
    let tenant = env.tenant_id().await;
    let desc = sprig_catalog::units::read(env.dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor");
    let home = desc.home;
    let rows = num("SPRIG_SPREAD_ROWS", 4_000);
    let write_s = num("SPRIG_SPREAD_WRITE_S", 30);
    let report = http_get(&env.gw[&home].1, "/admin/v1/engine/units").await;
    assert_eq!(
        report["shard_leaders"], "spread",
        "start the stack with SPRIGDB_ENGINE_SHARD_LEADERS=spread"
    );
    println!(
        "tenant {tenant}, home node {home}, voters {:?}, {rows} rows",
        desc.voters
    );

    let opts = env.opts(1, Some("nspread_db"));
    let mut c = Conn::new(env.opts(1, None)).await.unwrap();
    c.query_drop("DROP DATABASE IF EXISTS nspread_db")
        .await
        .unwrap();
    c.query_drop("CREATE DATABASE nspread_db").await.unwrap();
    c.query_drop(
        "CREATE TABLE nspread_db.t (id BIGINT NOT NULL PRIMARY KEY, k INT NOT NULL, \
         v VARCHAR(64) NOT NULL, pad VARCHAR(200) NOT NULL, KEY k (k))",
    )
    .await
    .unwrap();
    let mut c = Conn::new(opts.clone()).await.unwrap();
    let mut id = 0;
    while id < rows {
        let mut q = String::from("INSERT INTO t (id, k, v, pad) VALUES ");
        for n in 0..200 {
            if id >= rows {
                break;
            }
            if n > 0 {
                q.push(',');
            }
            q.push_str(&format!("({id},{},'init','{}')", id % 100, "p".repeat(100)));
            id += 1;
        }
        run_retrying(&mut c, &opts, &[q]).await;
    }
    let mut last: BTreeMap<u64, String> = (0..rows).map(|i| (i, "init".to_owned())).collect();

    // The table leaves the tenant's unit, four ways (shards numbered one
    // after another).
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
    println!(
        "split into {} shards in {:.1} s: units {units:?}",
        units.len(),
        t0.elapsed().as_secs_f64()
    );

    // The shards spread: leaders on at least two gateways, settled.
    let spread = |l: &BTreeMap<u64, u64>| l.values().copied().collect::<BTreeSet<u64>>();
    let mut seen;
    loop {
        let (l, _) = env.leaders(&units).await;
        seen = l;
        if seen.len() == units.len() && spread(&seen).len() >= 2 {
            // Settled: the same for two seconds.
            tokio::time::sleep(Duration::from_secs(2)).await;
            let (again, _) = env.leaders(&units).await;
            if again == seen {
                break;
            }
        }
        assert!(
            cut.elapsed() < Duration::from_secs(60),
            "the shards didn't spread: leaders {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!(
        "spread {:.1} s after the cutover: leaders {seen:?} ({} gateways)",
        cut.elapsed().as_secs_f64(),
        spread(&seen).len()
    );
    let first_spread = seen.clone();

    // Reads through the tenant's home (the session runs there) of shards
    // led elsewhere: exact, and they move no leadership.
    check(&mut c, &last).await;
    let (after_reads, _) = env.leaders(&units).await;
    assert_eq!(
        after_reads, first_spread,
        "reads moved a shard's leadership"
    );
    println!("reads through the home of shards led elsewhere: exact; leaders unchanged");

    // Phase 1: one-shard writes (an unindexed column by primary key).
    let w1 = phase(&env, &units, &opts, rows, write_s, "one", false).await;
    last.extend(w1);
    check(&mut c, &last).await;
    // Phase 2: two rows per transaction, mostly in two shards (SE142).
    let w2 = phase(&env, &units, &opts, rows, write_s, "two", true).await;
    last.extend(w2);
    check(&mut c, &last).await;
    let (now, _) = env.leaders(&units).await;
    println!("after the writes: leaders {now:?}");

    // Writes stopped: the shards spread again once their holds end.
    let recover = Duration::from_secs(num("SPRIG_SPREAD_RECOVER_S", 240));
    let t1 = Instant::now();
    loop {
        let (l, _) = env.leaders(&units).await;
        if l.len() == units.len() && spread(&l).len() >= 2 {
            println!(
                "spread again {:.1} s after the writes stopped: leaders {l:?}",
                t1.elapsed().as_secs_f64()
            );
            break;
        }
        assert!(
            t1.elapsed() < recover,
            "the shards didn't spread again within {recover:?}: {l:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    check(&mut c, &last).await;
    println!("done at {}", now_ms());
}

/// Every row by a scan, the count, rows by the secondary index and point
/// reads by primary key: as last acknowledged. A read refused as retryable
/// (a leadership on its way) is read again.
async fn check(c: &mut Conn, last: &BTreeMap<u64, String>) {
    for attempt in 0..50 {
        match try_check(c, last).await {
            Ok(()) => return,
            Err(e) if matches!(code(&e), Some(39110 | 1213 | 1205)) && attempt < 49 => {
                println!("a read was refused as retryable, read again: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("reading: {e}"),
        }
    }
}

async fn try_check(c: &mut Conn, last: &BTreeMap<u64, String>) -> mysql_async::Result<()> {
    let got: Vec<(u64, String)> = c.query("SELECT id, v FROM t").await?;
    let got: BTreeMap<u64, String> = got.into_iter().collect();
    assert_eq!(got.len(), last.len(), "rows by a scan");
    let wrong = last.iter().filter(|(i, v)| got.get(i) != Some(v)).count();
    assert_eq!(
        wrong, 0,
        "rows with another value than the last acknowledged"
    );
    let count: Option<u64> = c.query_first("SELECT COUNT(*) FROM t").await?;
    assert_eq!(count, Some(last.len() as u64));
    let by_k: Option<u64> = c.query_first("SELECT COUNT(*) FROM t WHERE k = 7").await?;
    assert_eq!(
        by_k,
        Some(last.keys().filter(|i| *i % 100 == 7).count() as u64),
        "rows by the secondary index"
    );
    for i in (0..last.len() as u64).step_by(97) {
        let one: Option<String> = c
            .query_first(format!("SELECT v FROM t WHERE id = {i}"))
            .await?;
        assert_eq!(one.as_ref(), last.get(&i), "point read of row {i}");
    }
    Ok(())
}

/// Sums every gateway's count of spread shards lost by their preferred
/// node.
async fn losses(env: &Env, units: &BTreeSet<u64>) -> u64 {
    env.leaders(units)
        .await
        .1
        .iter()
        .map(|r| r["shard_leader_losses"].as_u64().unwrap_or(0))
        .sum()
}

/// One write phase of `write_s` seconds through gateway 1: one-row updates
/// of an unindexed column by primary key (one shard each), or with `two`
/// two rows per transaction (mostly two shards). Returns the acknowledged
/// values; prints the rate, the retries and the leadership moves.
async fn phase(
    env: &Arc<Env>,
    units: &BTreeSet<u64>,
    opts: &OptsBuilder,
    rows: u64,
    write_s: u64,
    name: &str,
    two: bool,
) -> BTreeMap<u64, String> {
    let stop = Arc::new(AtomicBool::new(false));
    let watcher = watch_moves(Arc::clone(env), units.clone(), Arc::clone(&stop));
    let losses0 = losses(env, units).await;
    let terms0 = env.terms(units).await;
    let mut c = Conn::new(opts.clone()).await.unwrap();
    let mut acked = BTreeMap::new();
    let (mut ops, mut retries) = (0u64, 0u64);
    let t0 = Instant::now();
    let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ u64::from(two);
    while t0.elapsed() < Duration::from_secs(write_s) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let a = x % rows;
        let b = (x >> 20) % rows;
        ops += 1;
        let val = format!("{name}{ops}");
        let q: Vec<String> = if two && a != b {
            vec![
                "BEGIN".into(),
                format!("UPDATE t SET v = '{val}' WHERE id = {a}"),
                format!("UPDATE t SET v = '{val}' WHERE id = {b}"),
                "COMMIT".into(),
            ]
        } else {
            vec![format!("UPDATE t SET v = '{val}' WHERE id = {a}")]
        };
        retries += run_retrying(&mut c, opts, &q).await;
        acked.insert(a, val.clone());
        if two && a != b {
            acked.insert(b, val);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let secs = t0.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let moves = watcher.await.unwrap();
    let lost = losses(env, units).await - losses0;
    let terms1 = env.terms(units).await;
    let changes: BTreeMap<u64, u64> = terms1
        .iter()
        .map(|(u, t)| (*u, t.saturating_sub(terms0.get(u).copied().unwrap_or(*t))))
        .collect();
    let all: u64 = changes.values().sum();
    let total: u64 = moves.values().sum();
    println!(
        "{name}: {ops} transactions in {secs:.1} s ({:.0}/s), {retries} retries ({:.1}% of \
         transactions); leadership moves seen {total} ({:.2} per shard per minute; per unit \
         {moves:?}); spread shards lost by their preferred node {lost}; leadership changes by \
         Raft term {all} ({:.2} per shard per minute; per unit {changes:?})",
        ops as f64 / secs,
        retries as f64 * 100.0 / ops.max(1) as f64,
        total as f64 * 60.0 / secs / units.len() as f64,
        all as f64 * 60.0 / secs / units.len() as f64,
    );
    acked
}
