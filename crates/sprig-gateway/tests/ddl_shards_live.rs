//! N2 M16's live gate (step 8): online schema changes of a table split
//! eight ways while `sysbench oltp_read_write` runs against it.
//!
//! The table is sysbench's `sbtest1` (`SPRIG_DDL_LIVE_ROWS` rows, default
//! 500,000), with one extra column, split eight ways out of the tenant's
//! unit (its shard leaders spread over the gateways when the stack runs
//! with `SPRIGDB_ENGINE_SHARD_LEADERS=spread`). A baseline run gives the
//! p99 latency before; then, with sysbench running through gateways 2 and
//! 3 (gateway 1 alone with one gateway), gateway 1 makes four changes one
//! after another:
//!
//! 1. `ADD INDEX kp (pad)` (built online, shard by shard: SE1666);
//! 2. `ADD UNIQUE INDEX uc (c, id)`;
//! 3. `DROP COLUMN extra` (a version-only change);
//! 4. `MODIFY pad CHAR(59)`, a narrowing that rewrites every row,
//!    only with `SPRIG_DDL_LIVE_REWRITE=1`: step 5b (SE1665) builds the
//!    table's next row generation online, per shard on each shard's
//!    leader (before it the rewrite copied the table on one node: 16
//!    minutes for 500,000 rows under load, and 1412 for transactions that
//!    began before it switched).
//!
//! `SPRIG_DDL_LIVE_WAYS` (default 8) shards; 1 leaves the table whole (the
//! bar the split runs compare with).
//!
//! The gate: no client statement fails (sysbench stops at any error but
//! the write conflicts a client retries, 1213, 1205 and 1020, whose rate
//! during the changes stays within twice the baseline's, or one point above it),
//! the p99 during the changes is within `SPRIG_DDL_LIVE_P99_RATIO` (1.5)
//! times the baseline's, `information_schema.SPRIG_DDL_JOBS` shows the
//! build while it runs, and every index answers as the table does (count
//! and checksum through the index equal a scan's).
//!
//! Needs `sysbench` on the PATH (skips otherwise) and the stack of
//! `tools/live/stack.sh`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true \
//!   SPRIGDB_ENGINE_SHARD_LEADERS=spread tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test ddl_shards_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    missing_docs
)]

use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Row, SslOpts};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DB: &str = "ddl_shards_live";

fn opt(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|s| !s.is_empty())
}

fn var(name: &str) -> String {
    opt(name).unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

fn num(name: &str, default: u64) -> u64 {
    opt(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

async fn connect(addr: &str) -> Conn {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let o = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false);
    Conn::new(o).await.expect("login")
}

async fn must(c: &mut Conn, q: &str) {
    c.query_drop(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// `shards:split` with `body` on the tenant's home, then waits until the
/// job retired; the split's answer.
async fn split_and_wait(http: &str, tenant: u64, body: &Value) -> Value {
    // A retryable 39110 (the shard still gathering on the home with shard
    // leaders spread, SE2033) is asked again for up to a minute.
    let t0 = Instant::now();
    let (st, v) = loop {
        let (st, v) = http_post(http, "/admin/v1/engine/shards:split", body).await;
        let retry = st == 409 && v["code"].as_u64() == Some(39110) && v["retryable"] == true;
        if !retry || t0.elapsed() > Duration::from_secs(60) {
            break (st, v);
        }
        println!("split {body} answered {st} {v}; again");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert_eq!(st, 200, "split {body}: {v}");
    let job = v["job"].as_u64().unwrap();
    let t0 = Instant::now();
    loop {
        let (_, l) = http_post(
            http,
            "/admin/v1/engine/shards:list",
            &json!({"tenant": tenant}),
        )
        .await;
        let jobs = l["jobs"].as_array().cloned().unwrap_or_default();
        if !jobs.is_empty()
            && jobs
                .iter()
                .filter(|j| j["job"].as_u64() == Some(job))
                .all(|j| j["phase"] == "retired")
        {
            println!("split {job} ({body}) cut over in {:?}", t0.elapsed());
            return v;
        }
        assert!(t0.elapsed() < Duration::from_secs(3600), "split: {l}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The live tenant's id, from the global directory.
async fn tenant_id(global: &dyn MetaStore, name: &str) -> u64 {
    let prefix = global.tier().key("tenants/").unwrap();
    let page = global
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
        if let Ok(r) = sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
            && r.body.name == name
        {
            return r.body.tenant_id;
        }
    }
    panic!("no tenant {name} in the directory");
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

/// What one sysbench run reported.
#[derive(Debug, Clone, Copy, Default)]
struct Bench {
    /// Transactions.
    txns: u64,
    /// Refusals the client retries (sysbench's ignored errors: 1213, 1205
    /// and 1020, its own default list, and 1412, which asks for the
    /// transaction to be retried; any other error stops the run and fails
    /// the test).
    errors: u64,
    /// The 99th percentile latency, ms.
    p99_ms: f64,
}

/// Each second's 99th percentile latency (ms) and transactions per second
/// from sysbench's interim reports (`[ 5s ] thds: 16 tps: 81.00 ... lat
/// (ms,99%): 123.45 ...`), with `SPRIG_DDL_LIVE_REPORT=1` (to tell a short
/// stall from a slow run, and a second in which nothing committed).
fn per_second(out: &str) -> (Vec<f64>, Vec<f64>) {
    let num_after = |l: &str, label: &str| -> Option<f64> {
        l.split_once(label)?
            .1
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    };
    out.lines()
        .filter(|l| l.trim_start().starts_with('['))
        .filter_map(|l| Some((num_after(l, "lat (ms,99%):")?, num_after(l, " tps:")?)))
        .unzip()
}

/// The number after `label` on its line of sysbench's report.
fn after(out: &str, label: &str) -> Option<f64> {
    out.lines()
        .find(|l| l.trim_start().starts_with(label))?
        .trim_start()
        .strip_prefix(label)?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// Sets its flag when dropped: the loads stop when a step panics.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// How long a `run` may last past its `--time` before the test stops it:
/// sysbench waits for its statements in flight, and a statement the server
/// never answers would hold the load, and with it the test, until its
/// timeout (a failed step stops the loads only between runs).
const RUN_GRACE: Duration = Duration::from_secs(120);

/// The output of sysbench `child` running `cmd` (`--time` `secs`): read as
/// it goes, and the run killed (the test fails, naming the hang) once it
/// lasts `RUN_GRACE` past its time. `prepare` is never cut.
fn finish_within(mut child: std::process::Child, cmd: &str, secs: u64) -> std::process::Output {
    use std::io::Read;
    let drain = |mut r: Box<dyn Read + Send>| {
        std::thread::spawn(move || {
            let mut b = Vec::new();
            let _ = r.read_to_end(&mut b);
            b
        })
    };
    let out_r = drain(Box::new(child.stdout.take().expect("piped stdout")));
    let err_r = drain(Box::new(child.stderr.take().expect("piped stderr")));
    let limit = (cmd == "run").then(|| Duration::from_secs(secs) + RUN_GRACE);
    let t0 = Instant::now();
    let status = loop {
        if let Some(st) = child.try_wait().expect("sysbench waits") {
            break st;
        }
        if limit.is_some_and(|l| t0.elapsed() > l) {
            let _ = child.kill();
            let _ = child.wait();
            let text = String::from_utf8_lossy(&out_r.join().unwrap_or_default()).into_owned();
            panic!(
                "sysbench {cmd} still running {:?} after its {secs} s: the server didn't answer its statements\n{text}",
                t0.elapsed()
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    std::process::Output {
        status,
        stdout: out_r.join().unwrap_or_default(),
        stderr: err_r.join().unwrap_or_default(),
    }
}

/// One sysbench command (`prepare` or `run`) through gateway `addr`.
fn sysbench(addr: &str, cmd: &str, rows: u64, threads: u64, secs: u64) -> Bench {
    sysbench_report(addr, cmd, rows, threads, secs).0
}

/// [`sysbench`], with each second's p99 and transactions when
/// `SPRIG_DDL_LIVE_REPORT=1` (else none).
fn sysbench_report(
    addr: &str,
    cmd: &str,
    rows: u64,
    threads: u64,
    secs: u64,
) -> (Bench, (Vec<f64>, Vec<f64>)) {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let report = opt("SPRIG_DDL_LIVE_REPORT").as_deref() == Some("1") && cmd == "run";
    let out = Command::new("sysbench")
        .args([
            "oltp_read_write".to_owned(),
            "--db-driver=mysql".to_owned(),
            format!("--mysql-host={host}"),
            format!("--mysql-port={port}"),
            format!("--mysql-user={}", var("SPRIG_LIVE_USER")),
            format!("--mysql-password={}", var("SPRIG_LIVE_PASSWORD")),
            format!("--mysql-db={DB}"),
            // sysbench 1.0's TLS setup fails without client key files
            // (error 2026); the gate measures the changes, not TLS.
            "--mysql-ssl=off".to_owned(),
            "--db-ps-mode=disable".to_owned(),
            // 39110 (40001): with spread leaders a transaction whose units
            // are led on several nodes is refused while their leadership
            // gathers on one node; the client retries it as it does a 1213.
            "--mysql-ignore-errors=1213,1205,1020,1412,39110".to_owned(),
            "--tables=1".to_owned(),
            format!("--table-size={rows}"),
            format!("--threads={threads}"),
            format!("--time={secs}"),
            "--percentile=99".to_owned(),
            format!("--report-interval={}", u8::from(report)),
            cmd.to_owned(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("sysbench runs");
    let out = finish_within(out, cmd, secs);
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !text.contains("FATAL") && !err.contains("FATAL"),
        "sysbench {cmd} stopped at an error: {text}\n{err}"
    );
    assert!(
        out.status.success(),
        "sysbench {cmd} failed: {text}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    (
        Bench {
            txns: after(&text, "transactions:").unwrap_or(0.0) as u64,
            errors: after(&text, "ignored errors:").unwrap_or(0.0) as u64,
            p99_ms: after(&text, "99th percentile:").unwrap_or(0.0),
        },
        per_second(&text),
    )
}

/// Count and checksum of `sbtest1` through index `ix` (`None`: a scan
/// that uses no index), over rows `cond` selects.
async fn digest(c: &mut Conn, ix: Option<&str>, cond: &str) -> (u64, u64) {
    let hint = match ix {
        Some(i) => format!("FORCE INDEX ({i})"),
        None => "IGNORE INDEX (k_1, kp, uc)".to_owned(),
    };
    let q = format!(
        "SELECT COUNT(*), COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, k, c, pad))), 0) \
         FROM sbtest1 {hint} WHERE {cond}"
    );
    // A read meeting a leader change (with spread leaders) answers a
    // retryable 1213 or 39110: it reads again. One read of the whole table
    // can take a minute itself, so the window is 10 minutes, not one read
    // (SE2321: a single move at 65 s failed the read past a 60 s window).
    let t0 = Instant::now();
    let r: Row = loop {
        let t1 = Instant::now();
        match c.query_first(&q).await {
            Ok(r) => break r.unwrap(),
            Err(mysql_async::Error::Server(e))
                if matches!(e.code, 1213 | 39110) && t0.elapsed() < Duration::from_secs(600) =>
            {
                println!(
                    "digest read answered {} after {:?}; again",
                    e.code,
                    t1.elapsed()
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => panic!("{q}: {e}"),
        }
    };
    (r.get(0).unwrap(), r.get(1).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs sysbench and the stack of tools/live/stack.sh with a tenant; tools/live/README.md"]
async fn four_changes_of_a_split_table_under_sysbench() {
    if Command::new("sysbench").arg("--version").output().is_err() {
        println!("skipped: no sysbench on the PATH");
        return;
    }
    let (Some(etcd), Some(tenant_name)) = (opt("SPRIG_LIVE_ETCD"), opt("SPRIG_LIVE_TENANT")) else {
        println!("skipped: needs SPRIG_LIVE_ETCD and SPRIG_LIVE_TENANT");
        return;
    };
    let rows = num("SPRIG_DDL_LIVE_ROWS", 500_000);
    let threads = num("SPRIG_DDL_LIVE_THREADS", 16);
    let base_secs = num("SPRIG_DDL_LIVE_BASE_SECONDS", 60);
    let ratio = opt("SPRIG_DDL_LIVE_P99_RATIO")
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(1.5);
    let gw1 = var("SPRIG_LIVE_GW1_MARIADB");
    let load: Vec<String> = ["SPRIG_LIVE_GW2_MARIADB", "SPRIG_LIVE_GW3_MARIADB"]
        .iter()
        .filter_map(|v| opt(v))
        .collect();
    let load = if load.is_empty() {
        vec![gw1.clone()]
    } else {
        load
    };
    let cfg = EtcdConfig::new(vec![etcd]);
    let dc_id = sprig_common::ids::DcId::new(opt("SPRIG_LIVE_DC").unwrap_or_else(|| "dc-a".into()))
        .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let tenant = tenant_id(global.as_ref(), &tenant_name).await;
    let home = sprig_catalog::units::read(dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant's unit descriptor")
        .home;
    let http = var(&format!("SPRIG_LIVE_GW{home}_HTTP"));
    println!(
        "tenant {tenant}, home node {home}, {rows} rows, {threads} threads per load gateway, load through {load:?}"
    );

    let mut c = connect(&gw1).await;
    must(&mut c, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    must(&mut c, &format!("CREATE DATABASE {DB}")).await;
    must(&mut c, &format!("USE {DB}")).await;
    let t0 = Instant::now();
    let g = gw1.clone();
    tokio::task::spawn_blocking(move || sysbench(&g, "prepare", rows, 8, 0))
        .await
        .unwrap();
    println!("prepared {rows} rows in {:?}", t0.elapsed());
    // sysbench exits 0 even when it can't connect: the rows must be there.
    let prepared: u64 = c
        .query_first("SELECT COUNT(*) FROM sbtest1")
        .await
        .unwrap_or_else(|e| panic!("sysbench prepare made no table: {e}"))
        .unwrap_or(0);
    assert_eq!(prepared, rows, "sysbench prepare");
    must(
        &mut c,
        "ALTER TABLE sbtest1 ADD COLUMN extra INT NOT NULL DEFAULT 0",
    )
    .await;

    // Split eight ways out of the tenant's unit: one job splits at most four
    // ways, so four ways first, then each new shard in two.
    let ways = num("SPRIG_DDL_LIVE_WAYS", 8);
    let t1 = Instant::now();
    let mut shards: Vec<u64> = if ways >= 2 {
        let first = split_and_wait(
            &http,
            tenant,
            &json!({"tenant": tenant, "object": "largest", "ways": ways.min(4)}),
        )
        .await;
        first["targets"]
            .as_array()
            .map(|t| t.iter().filter_map(|x| x["shard"].as_u64()).collect())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    while (shards.len() as u64) < ways && !shards.is_empty() {
        let shard = shards.remove(0);
        let reply = split_and_wait(
            &http,
            tenant,
            &json!({"tenant": tenant, "shard": shard, "ways": 2}),
        )
        .await;
        shards.extend(
            reply["targets"]
                .as_array()
                .map(|t| {
                    t.iter()
                        .filter_map(|x| x["shard"].as_u64())
                        .collect::<Vec<u64>>()
                })
                .unwrap_or_default(),
        );
    }
    println!(
        "split {} ways in {:?}: shards {shards:?}",
        shards.len(),
        t1.elapsed()
    );
    tokio::time::sleep(Duration::from_secs(5)).await;

    // The baseline.
    let base = {
        let runs: Vec<_> = load
            .iter()
            .map(|g| {
                let g = g.clone();
                tokio::task::spawn_blocking(move || sysbench(&g, "run", rows, threads, base_secs))
            })
            .collect();
        let mut all = Vec::new();
        for r in runs {
            all.push(r.await.unwrap());
        }
        all
    };
    let base_p99 = base.iter().map(|b| b.p99_ms).fold(0.0, f64::max);
    println!("baseline: {base:?} (p99 {base_p99} ms)");
    // Write conflicts (1213, 1205, 1020) are a client's to retry; their
    // rate before the changes is the bar for the rate during them.
    let rate = |runs: &[Bench]| {
        let conflicts: u64 = runs.iter().map(|r| r.errors).sum();
        let total: u64 = runs.iter().map(|r| r.txns).sum();
        conflicts as f64 / total.max(1) as f64
    };
    let base_rate = rate(&base);
    println!(
        "baseline conflicts: {:.2} per 100 transactions",
        base_rate * 100.0
    );

    // sysbench runs back to back through the load gateways while the
    // changes go on.
    let stop = Arc::new(AtomicBool::new(false));
    // A failed step (a panic) stops the loads too: they run on blocking
    // threads the test's runtime waits for, so the test would otherwise
    // hang until its timeout (SE2320).
    let _stop_on_panic = StopOnDrop(Arc::clone(&stop));
    let t_load = Instant::now();
    let mut loaders = Vec::new();
    for g in &load {
        let (g, stop) = (g.clone(), Arc::clone(&stop));
        loaders.push(tokio::task::spawn_blocking(move || {
            let mut runs = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let at = t_load.elapsed().as_secs();
                let (b, (each, tps)) = sysbench_report(&g, "run", rows, threads, 20);
                // Each run's place in time, to tell which change a slow one
                // overlapped.
                if each.is_empty() {
                    println!("run at {at} s through {g}: {b:?}");
                } else {
                    println!(
                        "run at {at} s through {g}: {b:?}; each second's p99 {each:?}; each second's tps {tps:?}"
                    );
                }
                // A second in which no transaction committed (SE2321). A
                // run's first second is left out: it holds its 16 sessions'
                // connects and first statements (SE2322), and on a busy VM
                // it can end before any of them commits.
                let idle = tps.iter().skip(1).filter(|&&t| t == 0.0).count();
                runs.push((b, idle));
            }
            runs
        }));
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    // The jobs view, polled while the build runs.
    let seen = Arc::new(AtomicBool::new(false));
    let watcher = {
        let (seen, stop, gw) = (Arc::clone(&seen), Arc::clone(&stop), gw1.clone());
        tokio::spawn(async move {
            let mut w = connect(&gw).await;
            while !stop.load(Ordering::Relaxed) {
                let rows: Vec<Row> = w
                    .query(
                        "SELECT KIND, STATE, PROGRESS FROM information_schema.SPRIG_DDL_JOBS \
                         WHERE TABLE_SCHEMA = 'ddl_shards_live'",
                    )
                    .await
                    .unwrap_or_default();
                for r in &rows {
                    let kind: String = r.get(0).unwrap_or_default();
                    let state: String = r.get(1).unwrap_or_default();
                    let progress: Option<String> = r.get(2).unwrap_or(None);
                    if !seen.swap(true, Ordering::Relaxed) {
                        println!("SPRIG_DDL_JOBS: {kind} {state} {progress:?}");
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };
    let mut changes = vec![
        "ALTER TABLE sbtest1 ADD INDEX kp (pad)",
        "ALTER TABLE sbtest1 ADD UNIQUE INDEX uc (c, id)",
        "ALTER TABLE sbtest1 DROP COLUMN extra",
    ];
    if opt("SPRIG_DDL_LIVE_REWRITE").as_deref() == Some("1") {
        // A narrowing (sysbench's pads are 59 characters): every row is
        // rewritten, `kp` with it. (`VARCHAR(70)` reads through instead, and
        // rebuilds `kp` holding the table.)
        changes.push("ALTER TABLE sbtest1 MODIFY COLUMN pad CHAR(59) NOT NULL DEFAULT ''");
    }
    for q in changes {
        let t = Instant::now();
        println!("{q}: starts at {} s", t_load.elapsed().as_secs());
        must(&mut c, q).await;
        println!("{q}: {:?}", t.elapsed());
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    stop.store(true, Ordering::Relaxed);
    watcher.await.unwrap();
    let mut during = Vec::new();
    for l in loaders {
        during.extend(l.await.unwrap());
    }
    // Seconds in which nothing committed through a load gateway (with
    // `SPRIG_DDL_LIVE_REPORT=1`): the changes must never stop the writers
    // (SE2321).
    let idle: usize = during.iter().map(|(_, i)| i).sum();
    let during: Vec<Bench> = during.into_iter().map(|(b, _)| b).collect();
    let errors: u64 = during.iter().map(|b| b.errors).sum();
    let txns: u64 = during.iter().map(|b| b.txns).sum();
    let p99 = during.iter().map(|b| b.p99_ms).fold(0.0, f64::max);
    println!(
        "during the changes: {} runs, {txns} transactions, {errors} failed statements, worst run p99 {p99} ms (baseline {base_p99} ms, {:.2}x)",
        during.len(),
        p99 / base_p99.max(0.001)
    );
    println!("seconds with no transaction during the changes: {idle}");
    assert_eq!(
        idle, 0,
        "{idle} seconds with no transaction during the changes (writers stopped)"
    );
    // No statement failed (sysbench stops at anything but a conflict),
    // and conflicts stay near the baseline's rate.
    let during_rate = rate(&during);
    println!(
        "conflicts during the changes: {:.2} per 100 transactions",
        during_rate * 100.0
    );
    assert!(
        during_rate <= (base_rate * 2.0).max(base_rate + 0.01),
        "conflicts during the changes {during_rate:.4} vs baseline {base_rate:.4} ({errors} in {txns})"
    );
    assert!(
        seen.load(Ordering::Relaxed),
        "SPRIG_DDL_JOBS never showed the build"
    );

    // Every index answers as the table does.
    for (ix, cond) in [("k_1", "k >= 0"), ("kp", "pad > ''"), ("uc", "c > ''")] {
        let by_index = digest(&mut c, Some(ix), cond).await;
        let by_scan = digest(&mut c, None, cond).await;
        println!("{ix}: {by_index:?} through the index, {by_scan:?} by a scan");
        assert_eq!(by_index, by_scan, "index {ix} differs from the table");
    }
    let shown: Row = c
        .query_first("SHOW CREATE TABLE sbtest1")
        .await
        .unwrap()
        .unwrap();
    let text: String = shown.get(1).unwrap();
    assert!(!text.contains("`extra`"), "{text}");
    if opt("SPRIG_DDL_LIVE_REWRITE").as_deref() == Some("1") {
        assert!(text.contains("char(59)"), "{text}");
    }
    assert!(
        p99 <= base_p99 * ratio,
        "p99 {p99} ms during the changes is over {ratio}x the baseline's {base_p99} ms"
    );
    must(&mut c, &format!("DROP DATABASE {DB}")).await;
}
