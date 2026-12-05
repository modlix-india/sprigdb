//! A paused (SIGSTOP, not dead) leader's tenant fails over within M9's 5 s
//! RTO, loses no acknowledged write, and serves no stale read when it
//! wakes (pausefailover, SE1840–SE1842; M9 soak finding 7).
//!
//! Writers insert through every gateway that doesn't lead the tenant's
//! unit, one statement at a time on one connection each (as the soak's
//! writers do). The leader is stopped (`stack.sh pause`) for 15 s and woken
//! (`stack.sh cont`). Per round:
//!
//! - every writer's longest gap between acknowledgements across the pause
//!   is at most 5 s (a forwarded connection to the stopped leader closes
//!   once its entry node sees the new leader, SE1840, or once the stopped
//!   node misses its pings, SE1841; the client reconnects);
//! - a session opened straight on the leader before the pause, asked for
//!   the rows acknowledged during it right after the wake, answers all of
//!   them or fails (it is closed or moved): it never answers a subset;
//! - at the end every acknowledged row is there.
//!
//! The report lists every connect or statement slower than 300 ms after
//! the pause, and a probe session on the new leader itself (an insert and
//! `SELECT 1` every 100 ms until 8 s in) tells a slow writer from a slow
//! leader.
//!
//! On three gateways every node holds every unit (SE1840's path). With
//! placement on and four or five gateways, some writers enter through a
//! node holding no replica (SE1841 and SE1842's path).
//!
//! ```sh
//! tools/live/stack.sh up 3      # or: SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v SPRIGCTL | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_BIN SPRIG_LIVE_GATEWAYS=3
//! export SPRIG_LIVE_STACK=$PWD/tools/live/stack.sh
//! cargo test -p sprig-gateway --test pause_failover_live -- --ignored --nocapture --test-threads 1
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::many_single_char_names,
    clippy::cast_possible_truncation,
    missing_docs
)]

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// M9's recovery time objective.
const RTO: Duration = Duration::from_secs(5);
/// How long the leader stays stopped.
const HOLD: Duration = Duration::from_secs(15);
/// Pause rounds (the leadership moves each time).
const ROUNDS: usize = 3;
/// A statement that takes longer than this counts as stuck (the soak's
/// Redis writer gave up after 10 s).
const STUCK: Duration = Duration::from_secs(30);

fn var(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| panic!("live test run without {name}: see tools/live/README.md"))
}

fn gateways() -> u64 {
    std::env::var("SPRIG_LIVE_GATEWAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3)
}

fn opts(n: u64) -> OptsBuilder {
    let addr = var(&format!("SPRIG_LIVE_GW{n}_MYSQL"));
    let (host, port) = addr.rsplit_once(':').unwrap();
    OptsBuilder::default()
        .ip_or_hostname(host.to_owned())
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(Some("pf_db"))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
        .prefer_socket(false)
}

async fn connect(n: u64) -> Option<Conn> {
    match tokio::time::timeout(STUCK, Conn::new(opts(n))).await {
        Ok(Ok(c)) => Some(c),
        _ => None,
    }
}

async fn connect_nodb(n: u64) -> Conn {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match Conn::new(opts(n).db_name(None::<String>)).await {
            Ok(c) => return c,
            Err(e) if Instant::now() > deadline => panic!("login on gateway {n}: {e}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

fn stack(cmd: &str, n: u64) {
    let script = var("SPRIG_LIVE_STACK");
    let ok = std::process::Command::new(&script)
        .args([cmd, &format!("gw{n}")])
        .status()
        .unwrap()
        .success();
    assert!(ok, "{script} {cmd} gw{n}");
}

fn http_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_HTTP"))
}

async fn http_get(addr: &str, path: &str) -> serde_json::Value {
    let Ok(Ok(mut s)) =
        tokio::time::timeout(Duration::from_secs(2), tokio::net::TcpStream::connect(addr)).await
    else {
        return serde_json::Value::Null;
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    if s.write_all(req.as_bytes()).await.is_err() {
        return serde_json::Value::Null;
    }
    let mut out = Vec::new();
    if tokio::time::timeout(Duration::from_secs(2), s.read_to_end(&mut out))
        .await
        .is_err()
    {
        return serde_json::Value::Null;
    }
    let text = String::from_utf8_lossy(&out);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    serde_json::from_str(body).unwrap_or(serde_json::Value::Null)
}

/// The tenant's id: its unit's number.
fn tenant_id() -> u64 {
    let out = std::process::Command::new(format!("{}/sprigctl", var("SPRIG_LIVE_BIN")))
        .args([
            "--endpoint",
            &var("SPRIG_LIVE_ADMIN"),
            "-o",
            "json",
            "tenant",
            "show",
            &var("SPRIG_LIVE_TENANT"),
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    v["tenant_id"]
        .as_u64()
        .or_else(|| v["id"].as_u64())
        .unwrap()
}

/// The node every answering gateway names as `unit`'s leader, once they
/// agree (within 30 s).
async fn leader(unit: u64, skip: Option<u64>) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut seen = BTreeSet::new();
        for n in (1..=gateways()).filter(|n| Some(*n) != skip) {
            let v = http_get(&http_addr(n), "/admin/v1/engine/units").await;
            if let Some(l) = v["units"].as_array().and_then(|us| {
                us.iter()
                    .find(|u| u["unit"].as_u64() == Some(unit))
                    .and_then(|u| u["leader"].as_u64())
            }) {
                seen.insert(l);
            }
        }
        if seen.len() == 1 {
            return seen.into_iter().next().unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "the gateways don't agree on unit {unit}'s leader: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[derive(Default)]
struct Log {
    /// (writer, id, when acknowledged)
    acks: Vec<(u64, u64, Instant)>,
    /// (writer, error, when) for the run's report
    errors: Vec<(u64, String, Instant)>,
    /// (writer (0: the probe), what, started, took) for steps over `SLOW`
    slow: Vec<(u64, String, Instant, Duration)>,
}

/// A connect or statement slower than this is listed in the report.
const SLOW: Duration = Duration::from_millis(300);

fn note_slow(log: &Mutex<Log>, n: u64, what: impl FnOnce() -> String, started: Instant) {
    let took = started.elapsed();
    if took > SLOW {
        log.lock().unwrap().slow.push((n, what(), started, took));
    }
}

/// During the pause: a session on the new leader `at` itself inserts a
/// fresh row and reads `SELECT 1` every 100 ms until `until`, so a slow
/// writer can be told from a slow leader.
async fn probe(at: u64, round: usize, until: Instant, log: Arc<Mutex<Log>>) {
    let started = Instant::now();
    let Some(mut c) = connect(at).await else {
        log.lock()
            .unwrap()
            .errors
            .push((0, format!("probe connect to {at}"), Instant::now()));
        return;
    };
    note_slow(&log, 0, || format!("probe connect to {at}"), started);
    let mut k = 0;
    while Instant::now() < until {
        let id = 8_000_000_000_000_000 + round as u64 * 1_000_000 + k;
        k += 1;
        let started = Instant::now();
        let r = c
            .query_drop(format!("INSERT INTO t (id) VALUES ({id})"))
            .await;
        note_slow(&log, 0, || format!("probe insert on {at}: {r:?}"), started);
        let started = Instant::now();
        let r = c.query_drop("SELECT 1").await;
        note_slow(&log, 0, || format!("probe select on {at}: {r:?}"), started);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One writer through gateway `n` in round `round`: inserts ids
/// `n * 10^9 + round * 10^7 + i` one at a time (fresh in every round),
/// reconnecting after any error or stuck statement.
async fn writer(n: u64, round: usize, log: Arc<Mutex<Log>>, stop: Arc<AtomicBool>) {
    let mut i = n * 1_000_000_000 + round as u64 * 10_000_000;
    while !stop.load(Ordering::Relaxed) {
        let started = Instant::now();
        let conn = connect(n).await;
        note_slow(&log, n, || "connect".into(), started);
        let Some(mut c) = conn else {
            log.lock()
                .unwrap()
                .errors
                .push((n, "connect".into(), Instant::now()));
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let mut first = true;
        while !stop.load(Ordering::Relaxed) {
            let q = format!("INSERT INTO t (id) VALUES ({i})");
            let started = Instant::now();
            let r = tokio::time::timeout(STUCK, c.query_drop(q)).await;
            let was_first = std::mem::replace(&mut first, false);
            note_slow(
                &log,
                n,
                || {
                    format!(
                        "insert {i}{}",
                        if was_first {
                            " (first on its connection)"
                        } else {
                            ""
                        }
                    )
                },
                started,
            );
            match r {
                Ok(Ok(())) => {
                    log.lock().unwrap().acks.push((n, i, Instant::now()));
                    i += 1;
                }
                Ok(Err(e)) => {
                    let m = e.to_string();
                    // A duplicate means the statement committed before an
                    // earlier lost connection: the row is there, and the
                    // server answered, so it counts as acknowledged.
                    if m.contains("1062") || m.contains("Duplicate") {
                        log.lock().unwrap().acks.push((n, i, Instant::now()));
                        i += 1;
                        continue;
                    }
                    log.lock().unwrap().errors.push((n, m, Instant::now()));
                    break;
                }
                Err(_) => {
                    log.lock()
                        .unwrap()
                        .errors
                        .push((n, "stuck".into(), Instant::now()));
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// An error's code or first words, for a one-line report.
fn first_words(m: &str) -> String {
    m.find("ERROR ").map_or_else(
        || m.chars().take(60).collect(),
        |i| m[i..].chars().take(16).collect(),
    )
}

/// The longest gap between `w`'s acknowledgements that overlaps
/// `[from, to]`, measured from `from` when none came before it.
fn longest_gap(log: &Log, w: u64, from: Instant, to: Instant) -> Duration {
    let mut times: Vec<Instant> = log
        .acks
        .iter()
        .filter(|(n, _, _)| *n == w)
        .map(|(_, _, t)| *t)
        .collect();
    times.sort();
    let mut prev = from;
    let mut worst = Duration::ZERO;
    for t in times {
        if t <= from {
            prev = from;
            continue;
        }
        worst = worst.max(t.duration_since(prev));
        prev = t;
        if t > to {
            break;
        }
    }
    worst
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs `stack.sh up 3` (or placement on and 4–5 gateways) and SPRIG_LIVE_PORT, SPRIG_LIVE_BIN, SPRIG_LIVE_ADMIN, SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, SPRIG_LIVE_GW<n>_MYSQL/_HTTP, SPRIG_LIVE_GATEWAYS, SPRIG_LIVE_STACK; tools/live/README.md"]
async fn a_paused_leader_fails_over_within_the_rto_and_serves_no_stale_read() {
    assert!(gateways() >= 3, "a pause test needs 3 gateways or more");
    let unit = tenant_id();
    let mut c = connect_nodb(1).await;
    c.query_drop("CREATE DATABASE IF NOT EXISTS pf_db")
        .await
        .unwrap();
    c.query_drop("CREATE TABLE IF NOT EXISTS pf_db.t (id BIGINT PRIMARY KEY)")
        .await
        .unwrap();
    c.query_drop("DELETE FROM pf_db.t").await.unwrap();
    drop(c);
    let log = Arc::new(Mutex::new(Log::default()));
    let mut worst_all = Duration::ZERO;
    let mut stale_checks = 0;
    for round in 0..ROUNDS {
        let l = leader(unit, None).await;
        let entries: Vec<u64> = (1..=gateways()).filter(|n| *n != l).collect();
        println!("round {round}: unit {unit} led by gateway {l}; writers through {entries:?}");
        // A session served on the leader itself, opened before the pause.
        let mut on_leader = connect(l).await.expect("a session on the leader");
        on_leader.query_drop("SELECT 1").await.unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let tasks: Vec<_> = entries
            .iter()
            .map(|n| tokio::spawn(writer(*n, round, log.clone(), stop.clone())))
            .collect();
        tokio::time::sleep(Duration::from_secs(3)).await;
        let paused = Instant::now();
        stack("pause", l);
        // Another node leads while it is stopped (with placement on, the
        // home node may take it back after the wake: that's fine).
        let mut during_leader = leader(unit, Some(l)).await;
        while during_leader == l && paused.elapsed() < HOLD.saturating_sub(Duration::from_secs(2)) {
            tokio::time::sleep(Duration::from_millis(200)).await;
            during_leader = leader(unit, Some(l)).await;
        }
        println!(
            "round {round}: unit {unit} led by gateway {during_leader} {:.2} s into the pause",
            paused.elapsed().as_secs_f64()
        );
        assert_ne!(
            during_leader, l,
            "round {round}: no other gateway took the leadership during the pause"
        );
        let probing = tokio::spawn(probe(
            during_leader,
            round,
            paused + Duration::from_secs(8),
            log.clone(),
        ));
        tokio::time::sleep(HOLD.saturating_sub(paused.elapsed())).await;
        // What was acknowledged while it was stopped, then the wake.
        let during: Vec<u64> = log
            .lock()
            .unwrap()
            .acks
            .iter()
            .filter(|(_, _, t)| *t > paused)
            .map(|(_, id, _)| *id)
            .collect();
        let _ = probing.await;
        stack("cont", l);
        let woke = Instant::now();
        if !during.is_empty() {
            let list = during
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let q = format!("SELECT COUNT(*) FROM t WHERE id IN ({list})");
            match tokio::time::timeout(STUCK, on_leader.query_first::<u64, _>(q)).await {
                Ok(Ok(Some(k))) => {
                    assert_eq!(
                        k as usize,
                        during.len(),
                        "round {round}: the woken leader's session read {k} of the {} rows \
                         acknowledged during its pause: a stale read",
                        during.len()
                    );
                    stale_checks += 1;
                    println!("round {round}: the woken leader's session read all {k} rows");
                }
                Ok(other) => println!(
                    "round {round}: the woken leader's session: {other:?} (closed or moved: fine)"
                ),
                Err(e) => panic!("round {round}: the woken leader's session hung ({e})"),
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        stop.store(true, Ordering::Relaxed);
        for t in tasks {
            let _ = tokio::time::timeout(STUCK + Duration::from_secs(5), t).await;
        }
        {
            let g = log.lock().unwrap();
            let mut over: Vec<String> = Vec::new();
            for w in &entries {
                let gap = longest_gap(&g, *w, paused, woke);
                worst_all = worst_all.max(gap);
                // This round's errors, timed from the pause.
                let since: Vec<String> = g
                    .errors
                    .iter()
                    .filter(|(n, _, t)| n == w && *t >= paused)
                    .map(|(_, m, t)| {
                        format!(
                            "+{:.2} s {}",
                            t.duration_since(paused).as_secs_f64(),
                            first_words(m)
                        )
                    })
                    .collect();
                println!(
                    "round {round}: writer via gateway {w}: longest gap {:.2} s; errors since \
                     the pause: {since:?}",
                    gap.as_secs_f64()
                );
                if gap > RTO {
                    over.push(format!(
                        "writer via gateway {w} waited {:.2} s (errors: {since:?})",
                        gap.as_secs_f64()
                    ));
                }
            }
            // Slow connects and statements since the pause (0: the probe on
            // the new leader).
            for (n, what, started, took) in g.slow.iter().filter(|(_, _, t, _)| *t >= paused) {
                println!(
                    "round {round}: slow: {} at +{:.2} s took {:.2} s: {}",
                    if *n == 0 {
                        "probe".to_string()
                    } else {
                        format!("writer via gateway {n}")
                    },
                    started.duration_since(paused).as_secs_f64(),
                    took.as_secs_f64(),
                    what.chars().take(160).collect::<String>()
                );
            }
            assert!(
                over.is_empty(),
                "round {round}: across the pause of gateway {l} (RTO {} s): {over:?}",
                RTO.as_secs()
            );
        }
        let new = leader(unit, None).await;
        println!("round {round}: unit {unit} led by gateway {new} after the wake");
    }
    // No acknowledged row is lost.
    let acked: Vec<u64> = log
        .lock()
        .unwrap()
        .acks
        .iter()
        .map(|(_, id, _)| *id)
        .collect();
    let mut c = connect(1).await.unwrap();
    let mut missing = 0usize;
    for chunk in acked.chunks(1000) {
        let list = chunk
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let k: u64 = c
            .query_first(format!("SELECT COUNT(*) FROM t WHERE id IN ({list})"))
            .await
            .unwrap()
            .unwrap();
        missing += chunk.len() - k as usize;
    }
    let errors = log.lock().unwrap().errors.len();
    println!(
        "pause rounds: {ROUNDS}, acknowledged {}, missing {missing}, worst gap {:.2} s, \
         stale-read checks answered {stale_checks}, client errors {errors}",
        acked.len(),
        worst_all.as_secs_f64()
    );
    assert_eq!(missing, 0, "acknowledged rows lost");
}
