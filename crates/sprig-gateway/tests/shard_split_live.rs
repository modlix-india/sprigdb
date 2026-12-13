//! A table split into shard units under writes, on a cluster of replicated
//! gateways: the write pause at the cutover, no acknowledged write lost,
//! reads by primary key and by secondary index across the shards, and a
//! second split and a merge back.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test shard_split_live -- --ignored --nocapture
//! ```
//!
//! `SPRIG_SPLIT_ROWS` (default 20,000) and `SPRIG_SPLIT_PAD` (bytes of
//! padding per row, default 400) size the table; `SPRIG_SPLIT_WRITERS`
//! (default 4) writers update and insert rows through gateway 1 while the
//! split runs. The test works in a database of its own (`nsplit_db`),
//! dropped at the start and kept at the end for inspection. The final check
//! reads the table in primary-key ranges of `SPRIG_SPLIT_CHECK_CHUNK` rows
//! (default 50,000), so a table of any size is checked in bounded memory.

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

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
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

    async fn conn(&self, n: u64, db: Option<&str>) -> Conn {
        Conn::new(self.opts(n, db)).await.unwrap()
    }

    /// `POST /admin/v1/engine/shards:<action>` on the tenant's home.
    /// `shards:<action>` on gateway `home`. A retryable 39110 (a job's
    /// sources still gathering on the home with shard leaders spread,
    /// SE2033) is asked again for up to a minute, its message printed.
    async fn shards(&self, home: u64, action: &str, body: &Value) -> (u16, Value) {
        let t0 = Instant::now();
        loop {
            let (st, v) = http_post(
                &self.gw[&home].1,
                &format!("/admin/v1/engine/shards:{action}"),
                body,
            )
            .await;
            let retry = st == 409 && v["code"].as_u64() == Some(39110) && v["retryable"] == true;
            if !retry || t0.elapsed() > Duration::from_secs(60) {
                return (st, v);
            }
            println!("shards:{action} answered {st} {v}; again");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// What the writers saw.
#[derive(Default)]
struct Seen {
    /// Per row: the last acknowledged value.
    last: BTreeMap<u64, String>,
    /// Rows inserted (acknowledged).
    inserted: Vec<u64>,
    /// Per row: when its last acknowledged write started and ended (ms).
    when: BTreeMap<u64, (u64, u64)>,
    /// Every acknowledgement: (ms since the epoch, latency µs).
    acks: Vec<(u64, u64)>,
    /// Errors by code.
    errors: BTreeMap<String, u64>,
    /// The first few errors' texts.
    samples: Vec<String>,
}

fn pct(v: &mut [u64], p: f64) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    v[((v.len() - 1) as f64 * p) as usize]
}

/// The longest gap between consecutive acknowledgements inside `[from,
/// to]` (ms), and when it ended.
fn longest_gap(acks: &[(u64, u64)], from: u64, to: u64) -> (u64, u64) {
    let mut t: Vec<u64> = acks
        .iter()
        .map(|a| a.0)
        .filter(|t| *t >= from && *t <= to)
        .collect();
    t.sort_unstable();
    t.windows(2)
        .map(|w| (w[1] - w[0], w[1]))
        .max()
        .unwrap_or((0, 0))
}

async fn wait_retired(env: &Env, home: u64, tenant: u64, job: u64) -> u64 {
    let t0 = Instant::now();
    loop {
        let (_, v) = env.shards(home, "list", &json!({"tenant": tenant})).await;
        let jobs = v["jobs"].as_array().cloned().unwrap_or_default();
        let mine: Vec<&Value> = jobs
            .iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .collect();
        if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
            return now_ms();
        }
        assert!(
            t0.elapsed() < Duration::from_secs(3600),
            "job {job} didn't cut over in an hour: {v}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, and a tenant"]
async fn a_table_splits_and_merges_under_writes() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    let home = sprig_catalog::units::read(env.dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor")
        .home;
    let rows = num("SPRIG_SPLIT_ROWS", 20_000);
    let pad = num("SPRIG_SPLIT_PAD", 400) as usize;
    let writers = num("SPRIG_SPLIT_WRITERS", 4);
    println!("tenant {tenant}, home node {home}, {rows} rows of ~{pad} bytes, {writers} writers");

    let mut c = env.conn(1, None).await;
    c.query_drop("DROP DATABASE IF EXISTS nsplit_db")
        .await
        .unwrap();
    c.query_drop("CREATE DATABASE nsplit_db").await.unwrap();
    c.query_drop(
        "CREATE TABLE nsplit_db.t (id BIGINT NOT NULL PRIMARY KEY, k INT NOT NULL, \
         u VARCHAR(40) NOT NULL, v VARCHAR(64) NOT NULL, pad VARCHAR(2000) NOT NULL, \
         KEY k (k), UNIQUE KEY u (u))",
    )
    .await
    .unwrap();
    drop(c);

    // Load, four connections at once.
    let t0 = Instant::now();
    let filler = "x".repeat(pad);
    let mut loads = Vec::new();
    for part in 0..4u64 {
        let opts = env.opts(1, Some("nsplit_db"));
        let mut c = Conn::new(opts.clone()).await.unwrap();
        let filler = filler.clone();
        loads.push(tokio::spawn(async move {
            let mut id = part;
            while id < rows {
                let mut q = String::from("INSERT INTO t (id, k, u, v, pad) VALUES ");
                let mut n = 0;
                while id < rows && n < 200 {
                    if n > 0 {
                        q.push(',');
                    }
                    q.push_str(&format!("({id},{},'u{id}','init','{filler}')", id % 1000));
                    id += 4;
                    n += 1;
                }
                // A fresh tenant's leadership may still settle: retry.
                let mut tries = 0;
                while let Err(e) = c.query_drop(&q).await {
                    tries += 1;
                    assert!(tries < 100, "loading: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    // A closed session (the leadership moved): log in again.
                    if (!matches!(e, mysql_async::Error::Server(_))
                        || matches!(&e, mysql_async::Error::Server(s) if s.code == 39502))
                        && let Ok(n) = Conn::new(opts.clone()).await
                    {
                        c = n;
                    }
                }
            }
        }));
    }
    for l in loads {
        l.await.unwrap();
    }
    println!("loaded {rows} rows in {:.1} s", t0.elapsed().as_secs_f64());

    let seen = Arc::new(Mutex::new(Seen::default()));
    for id in 0..rows {
        seen.lock().unwrap().last.insert(id, "init".into());
    }
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for w in 0..writers {
        // Writers enter through a node holding no copy... or any node: a
        // connection goes to the tenant's leader at login.
        let opts = env.opts(1 + (w % 3), Some("nsplit_db"));
        let mut c = Conn::new(opts.clone()).await.unwrap();
        let seen = Arc::clone(&seen);
        let stop = Arc::clone(&stop);
        tasks.push(tokio::spawn(async move {
            let mut n = 0u64;
            let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ (w + 1);
            while !stop.load(Ordering::Relaxed) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                n += 1;
                let insert = n.is_multiple_of(10);
                let id = if insert {
                    rows + 1_000_000_000 * (w + 1) + n
                } else {
                    x % rows
                };
                let val = format!("w{w}n{n}");
                let q = if insert {
                    format!(
                        "INSERT INTO t (id, k, u, v, pad) VALUES ({id}, {}, 'u{id}', '{val}', 'p')",
                        id % 1000
                    )
                } else {
                    format!("UPDATE t SET v = '{val}' WHERE id = {id}")
                };
                // Retry a retryable refusal (a split's switch-over) at once.
                for _ in 0..200 {
                    let s = Instant::now();
                    match c.query_drop(&q).await {
                        Ok(()) => {
                            let mut g = seen.lock().unwrap();
                            g.acks.push((now_ms(), s.elapsed().as_micros() as u64));
                            if insert {
                                g.inserted.push(id);
                            }
                            g.last.insert(id, val.clone());
                            let end = now_ms();
                            g.when
                                .insert(id, (end - s.elapsed().as_millis() as u64, end));
                            break;
                        }
                        Err(e) => {
                            let server = matches!(&e, mysql_async::Error::Server(_));
                            let code = match &e {
                                mysql_async::Error::Server(s) => s.code.to_string(),
                                other => format!("{other}").chars().take(40).collect(),
                            };
                            *seen.lock().unwrap().errors.entry(code).or_default() += 1;
                            // A closed session (its node stopped leading the
                            // tenant, 39502) or a broken connection: log in
                            // again.
                            {
                                let mut g = seen.lock().unwrap();
                                if g.samples.len() < 6 {
                                    g.samples.push(format!(
                                        "{:.1}s {}",
                                        (now_ms() % 100_000) as f64 / 1000.0,
                                        e
                                    ));
                                }
                            }
                            if !server
                                || matches!(&e, mysql_async::Error::Server(s) if s.code == 39502)
                            {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                                if let Ok(n) = Conn::new(opts.clone()).await {
                                    c = n;
                                }
                            } else {
                                tokio::time::sleep(Duration::from_millis(2)).await;
                            }
                        }
                    }
                }
            }
        }));
    }

    let warm = Duration::from_secs(num("SPRIG_SPLIT_WARM_S", 5));
    tokio::time::sleep(warm).await;
    let mut report = Vec::new();
    // 1: the table leaves the tenant's unit, two ways.
    let s1 = now_ms();
    let (st, v) = env
        .shards(
            home,
            "split",
            &json!({"tenant": tenant, "object": "largest", "ways": 2}),
        )
        .await;
    assert_eq!(st, 200, "split: {v}");
    let job1 = v["job"].as_u64().unwrap();
    let e1 = wait_retired(&env, home, tenant, job1).await;
    report.push(("split out of the tenant's unit", s1, e1, v.clone()));
    tokio::time::sleep(Duration::from_secs(3)).await;
    // 2: one of its shards splits again.
    let first = v["targets"][0]["shard"].as_u64().unwrap();
    let s2 = now_ms();
    let (st, v2) = env
        .shards(
            home,
            "split",
            &json!({"tenant": tenant, "shard": first, "ways": 2}),
        )
        .await;
    assert_eq!(st, 200, "second split: {v2}");
    let job2 = v2["job"].as_u64().unwrap();
    let e2 = wait_retired(&env, home, tenant, job2).await;
    report.push(("split of a shard", s2, e2, v2.clone()));
    tokio::time::sleep(Duration::from_secs(3)).await;
    // 3: its two halves merge back.
    let a = v2["targets"][0]["shard"].as_u64().unwrap();
    let b = v2["targets"][1]["shard"].as_u64().unwrap();
    let s3 = now_ms();
    let (st, v3) = env
        .shards(home, "merge", &json!({"tenant": tenant, "shards": [a, b]}))
        .await;
    assert_eq!(st, 200, "merge: {v3}");
    let job3 = v3["job"].as_u64().unwrap();
    let e3 = wait_retired(&env, home, tenant, job3).await;
    report.push(("merge", s3, e3, v3.clone()));
    tokio::time::sleep(Duration::from_secs(3)).await;
    stop.store(true, Ordering::Relaxed);
    for t in tasks {
        t.await.unwrap();
    }

    // The pause and latency around each job.
    let g = std::mem::take(&mut *seen.lock().unwrap());
    let start = g.acks.iter().map(|a| a.0).min().unwrap_or(0);
    let mut before: Vec<u64> = g.acks.iter().filter(|a| a.0 < s1).map(|a| a.1).collect();
    let p99_before = pct(&mut before, 0.99);
    println!(
        "writes acknowledged {}, errors {:?}, p99 before the first job {} µs; first errors {:?}",
        g.acks.len(),
        g.errors,
        p99_before,
        g.samples
    );
    for (what, s, e, v) in &report {
        let mut during: Vec<u64> = g
            .acks
            .iter()
            .filter(|a| a.0 >= *s && a.0 <= *e)
            .map(|a| a.1)
            .collect();
        let (gap, at) = longest_gap(&g.acks, *s, e + 2_000);
        // Acknowledgements per 100 ms around the gap, and the slowest write
        // that finished in it.
        let lo = at.saturating_sub(gap + 300);
        let mut buckets = Vec::new();
        let mut t = lo;
        while t < at + 300 {
            buckets.push(g.acks.iter().filter(|a| a.0 >= t && a.0 < t + 100).count());
            t += 100;
        }
        let slow = g
            .acks
            .iter()
            .filter(|a| a.0 >= lo && a.0 <= at + 300)
            .map(|a| a.1)
            .max()
            .unwrap_or(0);
        println!(
            "  around the gap (ms since the epoch {lo}): acks per 100 ms {buckets:?}; slowest write there {slow} µs"
        );
        println!(
            "{what}: {:.1} s (from {:.1} s), longest gap between acknowledgements {gap} ms (ending at +{} ms from the job's start), p99 during {} µs; {}",
            (*e - *s) as f64 / 1000.0,
            (*s - start) as f64 / 1000.0,
            at.saturating_sub(*s),
            pct(&mut during, 0.99),
            v
        );
    }
    let (gap, _) = longest_gap(&g.acks, start, now_ms());
    println!("longest gap over the whole run: {gap} ms");

    // Every acknowledged write is there, read by primary key; the table's
    // count adds up; the secondary and unique indexes find rows. The table
    // is read in primary-key ranges of at most SPRIG_SPLIT_CHECK_CHUNK
    // expected rows (default 50,000), never whole: a gateway answers one
    // SELECT from memory, and 20M rows at once ran it short (39003, the
    // 11 Dec OCI window). The ranges cover every key from the lowest to the
    // highest, so a row nobody wrote is found in whichever range holds it.
    let mut c = env.conn(2, Some("nsplit_db")).await;
    let chunk = num("SPRIG_SPLIT_CHECK_CHUNK", 50_000).max(1) as usize;
    let keys: Vec<u64> = g.last.keys().copied().collect();
    let mut read = 0u64;
    let mut missing = 0;
    let mut wrong = 0;
    let mut extra = 0;
    let t_check = Instant::now();
    for (i, part) in keys.chunks(chunk).enumerate() {
        // [part's first key, the next part's first key); the first range is
        // open below and the last above.
        let lo = if i == 0 {
            String::new()
        } else {
            format!("id >= {}", part[0])
        };
        let hi = keys
            .get((i + 1) * chunk)
            .map(|k| format!("id < {k}"))
            .unwrap_or_default();
        let cond: Vec<&str> = [lo.as_str(), hi.as_str()]
            .into_iter()
            .filter(|c| !c.is_empty())
            .collect();
        let q = if cond.is_empty() {
            "SELECT id, v FROM t".to_owned()
        } else {
            format!("SELECT id, v FROM t WHERE {}", cond.join(" AND "))
        };
        let got: Vec<(u64, String)> = c.query(q.as_str()).await.unwrap();
        let got: BTreeMap<u64, String> = got.into_iter().collect();
        read += got.len() as u64;
        for (id, v) in &got {
            if !g.last.contains_key(id) {
                extra += 1;
                if extra <= 5 {
                    println!("row {id} ({v}): nobody wrote it");
                }
            }
        }
        for id in part {
            let v = &g.last[id];
            match got.get(id) {
                None => {
                    missing += 1;
                    let (a, b) = g.when.get(id).copied().unwrap_or((0, 0));
                    println!(
                        "missing row {id} ({}), last acknowledged {v}, written {a}..{b} ms (jobs started at {:?})",
                        if *id >= rows { "inserted" } else { "loaded" },
                        report.iter().map(|r| (r.1, r.2)).collect::<Vec<_>>()
                    );
                    let one: Option<(u64, String)> = c
                        .query_first(format!("SELECT id, v FROM t WHERE id = {id}"))
                        .await
                        .unwrap();
                    let by_u: Option<u64> = c
                        .query_first(format!("SELECT id FROM t WHERE u = 'u{id}'"))
                        .await
                        .unwrap();
                    println!("  point read by id: {one:?}; by its unique key: {by_u:?}");
                }
                Some(x) if x != v => {
                    wrong += 1;
                    if wrong < 5 {
                        println!("row {id}: {x}, last acknowledged {v}");
                    }
                }
                Some(_) => {}
            }
        }
    }
    println!(
        "checked {} rows in {} primary-key ranges of up to {chunk} in {:.1} s",
        keys.len(),
        keys.len().div_ceil(chunk).max(1),
        t_check.elapsed().as_secs_f64()
    );
    let count: Option<u64> = c.query_first("SELECT COUNT(*) FROM t").await.unwrap();
    let mut by_index = BTreeMap::new();
    for ix in ["PRIMARY", "k", "u"] {
        let n: Option<u64> = c
            .query_first(format!("SELECT COUNT(*) FROM t FORCE INDEX ({ix})"))
            .await
            .unwrap();
        println!("COUNT(*) by index {ix}: {n:?}");
        by_index.insert(ix, n);
    }
    // The unique index lists every row when its count is the table's. If
    // not, find a few rows it doesn't list, by point reads through it in
    // batches (bounded memory; it stops after five).
    if by_index["u"] != count {
        let mut lost: Vec<u64> = Vec::new();
        for part in keys.chunks(1_000) {
            let list: Vec<String> = part.iter().map(|id| format!("'u{id}'")).collect();
            let listed: Vec<u64> = c
                .query(format!(
                    "SELECT id FROM t FORCE INDEX (u) WHERE u IN ({})",
                    list.join(",")
                ))
                .await
                .unwrap();
            let listed: std::collections::BTreeSet<u64> = listed.into_iter().collect();
            let room = 5 - lost.len();
            lost.extend(
                part.iter()
                    .copied()
                    .filter(|id| !listed.contains(id))
                    .take(room),
            );
            if lost.len() >= 5 {
                break;
            }
        }
        println!("rows the unique index doesn't list: {lost:?}");
        if let Some(id) = lost.first() {
            let v: Option<(String, String)> = c
                .query_first(format!("SELECT u, v FROM t WHERE id = {id}"))
                .await
                .unwrap();
            println!(
                "  row {id}: {v:?}; written by the writers: {}",
                g.last.get(id).map_or("no", |_| "yes")
            );
        }
    }
    println!(
        "rows read {read}, expected {}, missing {missing}, other value {wrong}, nobody wrote {extra}, COUNT(*) {count:?}",
        g.last.len()
    );
    assert_eq!(missing, 0, "acknowledged rows are missing");
    assert_eq!(extra, 0, "rows nobody wrote");
    assert_eq!(read, g.last.len() as u64, "rows read");
    assert_eq!(count, Some(g.last.len() as u64));
    // A secondary index across the shards, and point reads by it.
    let by_k: Option<u64> = c
        .query_first("SELECT COUNT(*) FROM t WHERE k = 7")
        .await
        .unwrap();
    let want_k = g.last.keys().filter(|id| *id % 1000 == 7).count() as u64;
    assert_eq!(by_k, Some(want_k), "rows by the secondary index");
    let probe = g.inserted.last().copied().unwrap_or(5);
    let by_u: Option<u64> = c
        .query_first(format!("SELECT id FROM t WHERE u = 'u{probe}'"))
        .await
        .unwrap();
    assert_eq!(by_u, Some(probe), "a row by its unique key");
    // The unique key still refuses a duplicate.
    let dup = c
        .query_drop(format!(
            "INSERT INTO t (id, k, u, v, pad) VALUES (999999999999, 1, 'u{probe}', 'd', 'p')"
        ))
        .await;
    assert!(dup.is_err(), "a duplicate unique value was accepted");
    let (_, list) = env.shards(home, "list", &json!({"tenant": tenant})).await;
    println!("shards now: {list}");
    assert_eq!(
        wrong, 0,
        "rows hold a value other than their last acknowledged one"
    );
}
