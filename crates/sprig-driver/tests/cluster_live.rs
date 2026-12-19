//! The smart driver (SE2495) on a three-node live stack.
//!
//! - **d1**: with every node as a seed (one that doesn't lead first), 16
//!   sessions run 100 statements each and no login or request crosses a
//!   node-to-node hop (the nodes' forwarded-connection counters don't move);
//!   a reader session reads on a copy that isn't the leader. The current
//!   driver's single connection through the same non-leader seed is the
//!   control: its login is forwarded.
//! - **d2**: 16 sessions run bank transfers while the unit's leader (as the
//!   nodes report it just before the kill) is killed (`kill -9`), three
//!   times: every session has the new leader's answer to the `BEGIN` of a
//!   transfer begun after the kill within 0.3 s of a survivor naming the new
//!   leader (the driver's share; SE2695, after SE2503 and SE2547; the Go and
//!   Java rule), the balances still add up, and no acknowledged transfer is
//!   missing. Each round also prints when every session committed again
//!   (the new leader's first commits: the server's write path, no bound).
//! - **d2 frozen** (review18 #3): the same, but the leader's process is
//!   frozen (`stack.sh pause`, SIGSTOP: its sockets stay open and answer
//!   nothing) and resumed (`cont`) after the round: every session has an
//!   answer again within 0.6 s of the later of the election and the liveness
//!   timeout (2 s), which is how long a silent socket is waited for.
//!
//! ```sh
//! tools/live/stack.sh up 3 && tools/live/stack.sh tenant acme
//! eval "$(tools/live/stack.sh env acme | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_BIN=<target>/debug SPRIG_LIVE_PORT=<base port> SPRIG_OPS_STACK=$PWD/tools/live/stack.sh
//! cargo test --release -p sprig-driver --test cluster_live -- --ignored --nocapture --test-threads 1
//! ```
//!
//! Run it with `--release`: d2 times the driver's reopen, and a debug build
//! of the driver (its logins unoptimised) added 0.2-0.3 s to it (javasock,
//! SE2549), as the Go and Java runs don't.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    clippy::too_many_lines,
    clippy::cast_precision_loss,
    clippy::many_single_char_names
)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sprig_driver::{
    Cluster, ClusterOptions, ClusterSession, Config, Connection, Login, ReadFrom, Tls, Value,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const DB: &str = "smartdrv";

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: run against a live stack"))
}

fn base() -> u64 {
    var("SPRIG_LIVE_PORT").parse().unwrap()
}

fn native(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_NATIVE"))
}

fn cfg(seeds: &[String]) -> Config {
    let mut c = Config::new(
        &seeds.join(","),
        Login::Password {
            user: var("SPRIG_LIVE_USER"),
            password: var("SPRIG_LIVE_PASSWORD"),
        },
    );
    c.tls = Tls::Off;
    c.connect_timeout = Duration::from_secs(5);
    c
}

fn stack(args: &[&str]) {
    let st = std::process::Command::new("bash")
        .arg(var("SPRIG_OPS_STACK"))
        .args(args)
        .status()
        .expect("stack.sh");
    assert!(st.success(), "stack.sh {args:?}");
}

fn text(v: &Value) -> String {
    match v {
        Value::Int(n) => n.to_string(),
        Value::UInt(n) => n.to_string(),
        Value::Text(s) => s.clone(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        Value::Decimal(d) => format!("{d:?}"),
        other => format!("{other:?}"),
    }
}

fn num(v: &Value) -> i64 {
    match v {
        Value::Int(n) => *n,
        Value::UInt(n) => i64::try_from(*n).unwrap(),
        other => text(other).parse().unwrap_or_else(|_| panic!("{other:?}")),
    }
}

/// A plain `GET` of `path` at `addr`: the body; empty when nothing answers.
async fn http_get(addr: &str, path: &str) -> Option<String> {
    let mut s = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(addr))
        .await
        .ok()?
        .ok()?;
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.ok()?;
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut out))
        .await
        .ok()?
        .ok()?;
    let t = String::from_utf8_lossy(&out);
    t.split_once("\r\n\r\n").map(|(_, b)| b.to_owned())
}

/// `metric` on node `n` (readyz/metrics at B+90+n, gateways 1-5), summed
/// over the label sets holding every one of `labels`. A node that doesn't
/// answer fails the test: it never counts 0.
async fn metric(n: u64, metric: &str, labels: &[&str]) -> f64 {
    let addr = format!("127.0.0.1:{}", base() + 90 + n);
    let mut body = None;
    for _ in 0..20 {
        body = http_get(&addr, "/metrics").await;
        if body.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let body = body.unwrap_or_else(|| panic!("node {n}'s /metrics at {addr} doesn't answer"));
    let mut sum = 0.0;
    for l in body.lines() {
        let Some((name, v)) = l.rsplit_once(' ') else {
            continue;
        };
        if (name == metric || name.starts_with(&format!("{metric}{{")))
            && labels.iter().all(|x| name.contains(x))
        {
            sum += v.parse::<f64>().unwrap_or(0.0);
        }
    }
    sum
}

/// Native logins every node handed to another, and native connections it
/// relayed.
async fn hops() -> f64 {
    let mut sum = 0.0;
    for n in 1..=3 {
        sum += metric(n, "sprig_native_logins_total", &["result=\"forwarded\""]).await;
    }
    sum
}

async fn forwarded_connections() -> f64 {
    let mut sum = 0.0;
    for n in 1..=3 {
        sum += metric(
            n,
            "sprig_node_forwarded_connections_total",
            &["protocol=\"native\""],
        )
        .await;
    }
    sum
}

/// The gateway number whose native listener is `addr`.
fn gw_of(addr: &str) -> u64 {
    (1..=3u64)
        .find(|n| native(*n) == addr)
        .unwrap_or_else(|| panic!("{addr} is none of the 3 gateways"))
}

/// The gateway leading the unit as the nodes report it (its Raft id is its
/// number), if any node answers.
async fn raft_leader(unit: u64) -> Option<u64> {
    for n in 1..=3u64 {
        if let Some(x) = leader_of(n, unit).await
            && (1..=3).contains(&x)
        {
            return Some(x);
        }
    }
    None
}

/// The tenant's unit leader as node `n` knows it (`/admin/v1/engine/units`
/// at B+100n+1), by Raft id.
async fn leader_of(n: u64, unit: u64) -> Option<u64> {
    let body = http_get(
        &format!("127.0.0.1:{}", base() + 100 * n + 1),
        "/admin/v1/engine/units",
    )
    .await?;
    let v: serde_json::Value = serde_json::from_str(&body).ok()?;
    v["units"]
        .as_array()?
        .iter()
        .find(|u| u["unit"].as_u64() == Some(unit))
        .and_then(|u| u["leader"].as_u64())
}

fn tenant_id() -> u64 {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .arg("--endpoint")
        .arg(var("SPRIG_LIVE_ADMIN"))
        .args(["-o", "json", "tenant", "show", &var("SPRIG_LIVE_TENANT")])
        .output()
        .expect("sprigctl");
    let v: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).expect("tenant json");
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .expect("tenant id")
}

async fn all_seeds_cluster() -> Cluster {
    let seeds: Vec<String> = (1..=3).map(native).collect();
    Cluster::connect(&cfg(&seeds), ClusterOptions::default())
        .await
        .expect("cluster")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: needs `stack.sh up 3` and its env (see the file's header)"]
async fn d1_no_request_crosses_a_node_to_node_hop() {
    // Learn the leader, and set up.
    let probe = all_seeds_cluster().await;
    let leader = probe.layout().leader;
    let l = gw_of(&leader);
    println!("layout: {:?}", probe.layout());
    let s = probe.session(None).await.unwrap();
    for q in [
        format!("CREATE DATABASE IF NOT EXISTS {DB}"),
        format!("DROP TABLE IF EXISTS {DB}.d1"),
        format!("CREATE TABLE {DB}.d1 (id BIGINT PRIMARY KEY, v VARCHAR(20))"),
    ] {
        s.query(&q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    drop(s);
    drop(probe);
    let other = (1..=3u64).find(|n| *n != l).unwrap();

    // The control: today's driver, one connection through a node that
    // doesn't lead.
    let (h0, f0) = (hops().await, forwarded_connections().await);
    let conn = Connection::connect(&cfg(&[native(other)])).await.unwrap();
    let cs = conn.session(Some(DB)).await.unwrap();
    for i in 0..100i64 {
        cs.query_params("INSERT INTO d1 VALUES (?, 'old')", &[Value::Int(i)])
            .await
            .unwrap();
    }
    drop(cs);
    drop(conn);
    let (h1, f1) = (hops().await, forwarded_connections().await);
    println!(
        "D1 control (Connection via gw{other}, leader gw{l}): logins forwarded {h0} -> {h1}, \
         native connections forwarded {f0} -> {f1}"
    );
    assert!(h1 - h0 >= 1.0, "the control's login was handed on");

    // The smart driver, seeded with the non-leader first.
    let mut seeds = vec![native(other)];
    seeds.extend((1..=3).filter(|n| *n != other).map(native));
    let (h0, f0) = (hops().await, forwarded_connections().await);
    let c = Cluster::connect(&cfg(&seeds), ClusterOptions::default())
        .await
        .unwrap();
    assert_eq!(c.layout().leader, leader, "{:?}", c.layout());
    let mut tasks = Vec::new();
    for t in 0..16i64 {
        let s = c.session(Some(DB)).await.unwrap();
        tasks.push(tokio::spawn(async move {
            for i in 0..50i64 {
                let id = 1_000 + t * 1_000 + i;
                s.query_params("INSERT INTO d1 VALUES (?, 'new')", &[Value::Int(id)])
                    .await
                    .unwrap();
                let r = s
                    .query_params("SELECT v FROM d1 WHERE id = ?", &[Value::Int(id)])
                    .await
                    .unwrap();
                assert_eq!(text(&r.rows[0][0]), "new");
            }
            s.node().unwrap()
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap(), leader, "every session ran on the leader");
    }
    // Follower reads: a reader session on a copy reads a row written just
    // before, through its token.
    let w = c.session(Some(DB)).await.unwrap();
    w.query("INSERT INTO d1 VALUES (99999, 'fresh')")
        .await
        .unwrap();
    let token = w.ryw_token();
    let r = c.reader(Some(DB), ReadFrom::Follower).await.unwrap();
    r.read_after(&token);
    let got = r.query("SELECT v FROM d1 WHERE id = 99999").await.unwrap();
    let rn = r.node().unwrap();
    println!("reader session on {rn} (leader {leader}): {:?}", got.rows);
    assert_eq!(text(&got.rows[0][0]), "fresh");
    assert_ne!(rn, leader, "the reader reads on a copy");
    assert!(
        r.query("INSERT INTO d1 VALUES (99998, 'no')")
            .await
            .is_err(),
        "a reader session is read-only"
    );
    println!("sockets: {:?}", c.sockets());
    let (h1, f1) = (hops().await, forwarded_connections().await);
    println!(
        "D1 smart driver (seeds {seeds:?}): logins forwarded {h0} -> {h1}, \
         native connections forwarded {f0} -> {f1}"
    );
    assert!(
        (h1 - h0).abs() < f64::EPSILON && (f1 - f0).abs() < f64::EPSILON,
        "D1: no hop"
    );
}

/// One worker's record.
#[derive(Default)]
struct Worker {
    acked: Vec<i64>,
    /// When each acknowledged transfer began, beside its commit.
    starts: Vec<Instant>,
    commits: Vec<Instant>,
    /// When each transfer whose `BEGIN` was answered began, and the answer.
    answers: Vec<(Instant, Instant)>,
    errors: Vec<(Instant, String)>,
}

async fn transfer(
    s: &ClusterSession,
    uid: i64,
    a: i64,
    b: i64,
    x: i64,
    answered: &mut Option<Instant>,
) -> sprig_driver::Result<()> {
    let (lo, hi, dlo, dhi) = if a < b { (a, b, -x, x) } else { (b, a, x, -x) };
    s.query("BEGIN").await?;
    *answered = Some(Instant::now());
    s.query_params(
        "UPDATE bank SET bal = bal + ? WHERE id = ?",
        &[Value::Int(dlo), Value::Int(lo)],
    )
    .await?;
    s.query_params(
        "UPDATE bank SET bal = bal + ? WHERE id = ?",
        &[Value::Int(dhi), Value::Int(hi)],
    )
    .await?;
    s.query_params("INSERT INTO ledger VALUES (?)", &[Value::Int(uid)])
        .await?;
    s.query("COMMIT").await?;
    Ok(())
}

async fn worker(s: ClusterSession, w: u64, stop: Arc<AtomicBool>, rec: Arc<Mutex<Worker>>) {
    let mut seq = 0i64;
    let mut r = 0x9E37_79B9_7F4A_7C15u64 ^ (w + 1);
    while !stop.load(Ordering::Relaxed) {
        r ^= r << 13;
        r ^= r >> 7;
        r ^= r << 17;
        let a = i64::try_from(r % 100).unwrap() + 1;
        let b = i64::try_from((r >> 20) % 100).unwrap() + 1;
        if a == b {
            continue;
        }
        seq += 1;
        let uid = i64::try_from(w).unwrap() * 100_000_000 + seq;
        let began = Instant::now();
        let mut answered = None;
        let x = 1 + i64::try_from(r % 7).unwrap();
        let res = transfer(&s, uid, a, b, x, &mut answered).await;
        if let Some(t) = answered {
            rec.lock().unwrap().answers.push((began, t));
        }
        match res {
            Ok(()) => {
                let mut g = rec.lock().unwrap();
                g.acked.push(uid);
                g.starts.push(began);
                g.commits.push(Instant::now());
            }
            Err(e) => {
                rec.lock()
                    .unwrap()
                    .errors
                    .push((Instant::now(), e.to_string()));
                if s.in_transaction() {
                    let _ = s.query("ROLLBACK").await;
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: needs `stack.sh up 3` and its env (see the file's header)"]
async fn d2_sessions_serve_again_after_a_leader_kill_and_lose_no_acknowledged_write() {
    d2(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: needs `stack.sh up 3` and its env (see the file's header)"]
async fn d2_frozen_sessions_leave_a_frozen_leader_and_lose_no_acknowledged_write() {
    d2(true).await;
}

/// D2's three rounds: the leader killed (`kill -9`), or frozen (SIGSTOP)
/// and resumed after the round.
async fn d2(frozen: bool) {
    let what = if frozen { "froze" } else { "killed" };
    // A frozen node's sockets answer nothing: the driver waits this long.
    let liveness = sprig_driver::DEFAULT_LIVENESS_TIMEOUT;
    let bound = if frozen {
        Duration::from_millis(600)
    } else {
        Duration::from_millis(300)
    };
    let unit = tenant_id();
    let c = all_seeds_cluster().await;
    let s = c.session(None).await.unwrap();
    for q in [
        format!("CREATE DATABASE IF NOT EXISTS {DB}"),
        format!("DROP TABLE IF EXISTS {DB}.bank"),
        format!("DROP TABLE IF EXISTS {DB}.ledger"),
        format!("CREATE TABLE {DB}.bank (id INT PRIMARY KEY, bal BIGINT NOT NULL)"),
        format!("CREATE TABLE {DB}.ledger (id BIGINT PRIMARY KEY)"),
    ] {
        s.query(&q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    let rows: Vec<String> = (1..=100).map(|i| format!("({i}, 1000)")).collect();
    s.query(&format!("INSERT INTO {DB}.bank VALUES {}", rows.join(",")))
        .await
        .unwrap();
    drop(s);
    let mut report = Vec::new();
    let mut late = Vec::new();
    for round in 1..=3 {
        // The 16 sessions, all on one node: after a restart or a freeze the
        // node that came back may take its preferred leadership back while
        // they open (a leader move, not a failure), so they open again then.
        let mut sessions = Vec::new();
        for attempt in 1..=10 {
            sessions.clear();
            for _ in 0..16 {
                sessions.push(c.session(Some(DB)).await.unwrap());
            }
            let nodes: HashSet<String> = sessions.iter().filter_map(ClusterSession::node).collect();
            if nodes.len() == 1 {
                break;
            }
            println!(
                "round {round}: sessions opened on {nodes:?} (a leader move); again ({attempt})"
            );
            assert!(attempt < 10, "round {round}: the leader kept moving");
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        let leader = sessions[0].node().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let recs: Vec<Arc<Mutex<Worker>>> = (0..16)
            .map(|_| Arc::new(Mutex::new(Worker::default())))
            .collect();
        let mut tasks = Vec::new();
        for (w, (rec, s)) in recs.iter().zip(sessions).enumerate() {
            tasks.push(tokio::spawn(worker(
                s,
                u64::try_from(w).unwrap() + u64::try_from(round).unwrap() * 100,
                Arc::clone(&stop),
                Arc::clone(rec),
            )));
        }
        let mut l = gw_of(&leader);
        tokio::time::sleep(Duration::from_secs(3)).await;
        // Kill the unit's leader now, as the nodes report it: it may have
        // moved since the sessions opened (a restarted node takes its
        // preferred leadership back; SE2503).
        if let Some(now) = raft_leader(unit).await
            && now != l
        {
            println!(
                "round {round}: the leader moved from gw{l} to gw{now} since the sessions opened"
            );
            l = now;
        }
        stack(&[if frozen { "pause" } else { "kill" }, &format!("gw{l}")]);
        let killed = Instant::now();
        // The election's share: until a survivor names another leader.
        let survivors: Vec<u64> = (1..=3u64).filter(|n| *n != l).collect();
        let mut elected = None;
        while killed.elapsed() < Duration::from_secs(10) {
            for n in &survivors {
                if let Some(x) = leader_of(*n, unit).await
                    && x != l
                {
                    elected = Some(killed.elapsed());
                }
            }
            if elected.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // The old driver's path: connect again to the same address (a frozen
        // node accepts the TCP connection and never answers the login).
        let old = tokio::time::timeout(
            Duration::from_secs(2),
            Connection::connect(&cfg(&[native(l)])),
        )
        .await;
        println!(
            "round {round}: the current driver through the {what} address: {:?}",
            old.map(Result::err)
        );
        tokio::time::sleep(Duration::from_secs(8)).await;
        stop.store(true, Ordering::Relaxed);
        for t in tasks {
            t.await.unwrap();
        }
        let mut back = Vec::new();
        let mut answer = Vec::new();
        let mut acked = Vec::new();
        for (w, rec) in recs.iter().enumerate() {
            let g = rec.lock().unwrap();
            // Back: the first transfer begun after the kill commits (an
            // answer already on its way at the kill doesn't count; SE2503).
            let after = g
                .starts
                .iter()
                .zip(&g.commits)
                .find(|(s, _)| **s > killed)
                .map(|(_, c)| *c);
            let took = after.map(|t| t - killed);
            back.push(took);
            // Answered: the new leader answers the BEGIN of the first
            // transfer begun after the kill (SE2695).
            let ans = g
                .answers
                .iter()
                .find(|(s, _)| *s > killed)
                .map(|(_, a)| *a - killed);
            answer.push(ans);
            acked.extend(g.acked.iter().copied());
            let errs: Vec<&String> = g
                .errors
                .iter()
                .filter(|(t, _)| *t > killed)
                .map(|(_, e)| e)
                .take(3)
                .collect();
            println!(
                "round {round} worker {w}: {} commits, answered after {ans:?}, back after {took:?}, \
                 first errors {errs:?}",
                g.acked.len()
            );
        }
        let max = back
            .iter()
            .map(|t| t.unwrap_or(Duration::MAX))
            .max()
            .unwrap();
        let amax = answer
            .iter()
            .map(|t| t.unwrap_or(Duration::MAX))
            .max()
            .unwrap();
        // The driver's share (SE2695): from the election, and for a frozen
        // leader from the liveness timeout too (nothing can tell it sooner),
        // until every session has the new leader's answer. The first commits
        // after it are the server's write path just after an election: shown
        // (commit share), not bounded.
        let from = elected.map(|e| if frozen { e.max(liveness) } else { e });
        let share = from.map(|f| amax.saturating_sub(f));
        let commit_share = from.map(|f| max.saturating_sub(f));
        println!(
            "round {round}: {what} gw{l}; new leader named after {elected:?}; every session answered \
             after {amax:?} (driver share {share:?}), committing again after {max:?} (commit share \
             {commit_share:?}); new layout {:?}",
            c.layout()
        );
        // Nothing acknowledged is lost, and the money adds up.
        let check = c.session(Some(DB)).await.unwrap();
        let sum = check
            .query("SELECT CAST(SUM(bal) AS SIGNED) FROM bank")
            .await
            .unwrap();
        assert_eq!(
            num(&sum.rows[0][0]),
            100_000,
            "round {round}: the balances add up"
        );
        let mut present = HashSet::new();
        for chunk in acked.chunks(500) {
            let list: Vec<String> = chunk.iter().map(i64::to_string).collect();
            let r = check
                .query(&format!(
                    "SELECT id FROM ledger WHERE id IN ({})",
                    list.join(",")
                ))
                .await
                .unwrap();
            present.extend(r.rows.iter().map(|r| num(&r[0])));
        }
        let missing = acked.iter().filter(|u| !present.contains(*u)).count();
        let line = format!(
            "D2{} round {round}: {what} gw{l}; new leader named after {elected:?}; every session \
             answered after {amax:?} (driver share {share:?}), committing again after {max:?} (commit \
             share {commit_share:?}); {} acknowledged, {missing} missing",
            if frozen { " frozen" } else { "" },
            acked.len()
        );
        println!("{line}");
        report.push(line);
        assert_eq!(missing, 0, "round {round}: acknowledged writes lost");
        // The bound is checked after the three rounds, so a slow round
        // still shows the others' numbers.
        match share {
            None => late.push(format!("round {round}: no new leader named within 10 s")),
            Some(d) if d > bound => late.push(format!(
                "round {round}: driver share {d:?} over {bound:?} (answered after {amax:?}, back after \
                 {max:?}, election {elected:?})"
            )),
            Some(_) => {}
        }
        drop(check);
        stack(&[if frozen { "cont" } else { "start" }, &format!("gw{l}")]);
        // The node rejoins before the next round.
        let deadline = Instant::now() + Duration::from_secs(120);
        while leader_of(l, unit).await.is_none() {
            assert!(Instant::now() < deadline, "gw{l} didn't rejoin");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    for line in &report {
        println!("{line}");
    }
    assert!(late.is_empty(), "D2: {late:?}");
}
