//! A load tool for the native protocol against the MySQL wire: the same
//! statements, threads and duration on either side, one line of results.
//!
//! ```sh
//! native_bench --setup --mysql 127.0.0.1:45106 --user acme.app --password ... --db natbench --rows 100000 \
//!              --bench-user bench_u --bench-password ...
//! native_bench --side native --addr 127.0.0.1:45110 --user acme.app --password ... --db natbench \
//!              --workload point --threads 64 --seconds 20
//! native_bench --side mysql  --addr 127.0.0.1:45106 ... (the same)
//! native_bench --side cluster --addr 127.0.0.1:45110,127.0.0.1:45210 ... --max-sockets 1
//! ```
//!
//! `--side cluster` is the smart driver (SE2495): one `Cluster` for every
//! thread, each thread a session (a channel) on at most `--max-sockets`
//! sockets per node (default 1), on the node leading the tenant. The
//! others give each thread its own connection.
//!
//! Workloads (each thread has its own connection and session; statements
//! are prepared once per thread on both sides):
//! - `point`: `SELECT v FROM bench WHERE id = ?` with a random key;
//! - `insert`: `INSERT INTO bench_w (id, v) VALUES (?, ?)`, autocommit, with
//!   keys distinct per `--run` number;
//! - `update`: `UPDATE bench SET n = n + 1 WHERE id = ?`, autocommit;
//! - `scan`: `SELECT id, v, n FROM bench`, every row read; reported in
//!   rows per second.
//!
//! The first `--warmup` seconds (default 3) aren't counted. Output:
//! `side=.. workload=.. threads=.. ops=.. per_s=.. p50_us=.. p99_us=..`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    clippy::cast_precision_loss,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use sprig_driver::{Cluster, ClusterOptions, Config, Connection, Login, Tls, Value};

struct Args(HashMap<String, String>);

impl Args {
    fn parse() -> Self {
        let mut m = HashMap::new();
        let mut it = std::env::args().skip(1);
        while let Some(k) = it.next() {
            let k = k.trim_start_matches("--").to_owned();
            if matches!(k.as_str(), "setup" | "tls") {
                m.insert(k, "1".into());
            } else {
                m.insert(k, it.next().unwrap_or_default());
            }
        }
        Self(m)
    }

    fn get(&self, k: &str) -> String {
        self.0
            .get(k)
            .cloned()
            .unwrap_or_else(|| panic!("--{k} is required"))
    }

    fn num(&self, k: &str, d: u64) -> u64 {
        self.0.get(k).map_or(d, |v| v.parse().expect("a number"))
    }

    fn has(&self, k: &str) -> bool {
        self.0.contains_key(k)
    }
}

fn mysql_opts(addr: &str, user: &str, pw: &str, db: Option<&str>) -> mysql_async::Opts {
    let (h, p) = addr.rsplit_once(':').expect("host:port");
    mysql_async::OptsBuilder::default()
        .ip_or_hostname(h.to_owned())
        .tcp_port(p.parse().expect("port"))
        .user(Some(user.to_owned()))
        .pass(Some(pw.to_owned()))
        .db_name(db.map(str::to_owned))
        .prefer_socket(false)
        .into()
}

async fn setup(a: &Args) {
    let db = a.get("db");
    let rows = a.num("rows", 100_000);
    let bu = a.get("bench-user");
    let bp = a.get("bench-password");
    let mut c = mysql_async::Conn::new(mysql_opts(
        &a.get("mysql"),
        &a.get("user"),
        &a.get("password"),
        None,
    ))
    .await
    .expect("mysql login");
    for s in [
        format!("DROP DATABASE IF EXISTS {db}"),
        format!("CREATE DATABASE {db}"),
        format!(
            "CREATE TABLE {db}.bench (id BIGINT PRIMARY KEY, v VARCHAR(32) NOT NULL, n BIGINT NOT NULL)"
        ),
        format!("CREATE TABLE {db}.bench_w (id BIGINT PRIMARY KEY, v VARCHAR(32) NOT NULL)"),
        // The account both sides log in as (SQL-created, so it has a
        // SCRAM-SHA-256 verifier for the native side).
        format!("DROP USER IF EXISTS '{bu}'@'%'"),
        format!("CREATE USER '{bu}'@'%' IDENTIFIED BY '{bp}'"),
        format!("GRANT ALL ON {db}.* TO '{bu}'@'%'"),
    ] {
        c.query_drop(&s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    let mut id = 1u64;
    while id <= rows {
        let end = (id + 1000).min(rows + 1);
        let vals: Vec<String> = (id..end)
            .map(|i| format!("({i}, 'value-{i:08}', 0)"))
            .collect();
        c.query_drop(format!("INSERT INTO {db}.bench VALUES {}", vals.join(",")))
            .await
            .expect("seed");
        id = end;
    }
    println!("setup: {db}.bench has {rows} rows");
}

/// One thread's measurements: latencies of counted operations, and rows read.
#[derive(Default)]
struct Tally {
    lat_us: Vec<u32>,
    rows: u64,
}

fn us(d: Duration) -> u32 {
    u32::try_from(d.as_micros()).unwrap_or(u32::MAX)
}

/// A cheap per-thread random key in 1..=rows.
struct Keys(u64);

impl Keys {
    fn next(&mut self, rows: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % rows + 1
    }
}

const POINT: &str = "SELECT v FROM bench WHERE id = ?";
const INSERT: &str = "INSERT INTO bench_w (id, v) VALUES (?, ?)";
const UPDATE: &str = "UPDATE bench SET n = n + 1 WHERE id = ?";
const SCAN: &str = "SELECT id, v, n FROM bench";

async fn native_thread(a: Arc<Args>, t: u64, warm: Instant, stop: Arc<AtomicBool>) -> Tally {
    let mut cfg = Config::new(
        &a.get("addr"),
        Login::Password {
            user: a.get("user"),
            password: a.get("password"),
        },
    );
    if !a.has("tls") {
        cfg.tls = Tls::Off;
    }
    cfg.compression = Vec::new();
    let conn = Connection::connect(&cfg).await.expect("native login");
    let s = conn.session(Some(&a.get("db"))).await.expect("session");
    let workload = a.get("workload");
    let rows = a.num("rows", 100_000);
    let mut keys = Keys(0x9E37_79B9_7F4A_7C15 ^ (t + 1));
    let mut tally = Tally::default();
    let stmt = match workload.as_str() {
        "point" => Some(s.prepare(POINT).await.expect("prepare")),
        "insert" => Some(s.prepare(INSERT).await.expect("prepare")),
        "update" => Some(s.prepare(UPDATE).await.expect("prepare")),
        _ => None,
    };
    let mut seq = 0u64;
    // Distinct insert keys per invocation (`--run`), thread and operation.
    let run = a.num("run", 0);
    while !stop.load(Ordering::Relaxed) {
        let t0 = Instant::now();
        let read = match workload.as_str() {
            "point" => s
                .execute(
                    stmt.as_ref().unwrap(),
                    &[Value::Int(i64::try_from(keys.next(rows)).unwrap())],
                )
                .await
                .map(|r| r.rows.len() as u64),
            "insert" => {
                seq += 1;
                let id = i64::try_from(run * 1_000_000_000_000 + t * 1_000_000_000 + seq).unwrap();
                s.execute(
                    stmt.as_ref().unwrap(),
                    &[Value::Int(id), Value::Text(format!("w{id}"))],
                )
                .await
                .map(|_| 0)
            }
            "update" => s
                .execute(
                    stmt.as_ref().unwrap(),
                    &[Value::Int(i64::try_from(keys.next(rows)).unwrap())],
                )
                .await
                .map(|_| 0),
            "scan" => s.query(SCAN).await.map(|r| r.rows.len() as u64),
            "ping" => conn.ping().await.map(|_| 0),
            "pointq" => s
                .query(&format!(
                    "SELECT v FROM bench WHERE id = {}",
                    keys.next(rows)
                ))
                .await
                .map(|r| r.rows.len() as u64),
            w => panic!("unknown workload {w}"),
        };
        let n = read.unwrap_or_else(|e| panic!("native {workload}: {e}"));
        if t0 >= warm {
            tally.lat_us.push(us(t0.elapsed()));
            tally.rows += n;
        }
    }
    tally
}

fn native_cfg(a: &Args) -> Config {
    let mut cfg = Config::new(
        &a.get("addr"),
        Login::Password {
            user: a.get("user"),
            password: a.get("password"),
        },
    );
    if !a.has("tls") {
        cfg.tls = Tls::Off;
    }
    cfg.compression = Vec::new();
    cfg
}

async fn cluster_thread(
    a: Arc<Args>,
    cluster: Cluster,
    t: u64,
    warm: Instant,
    stop: Arc<AtomicBool>,
) -> Tally {
    let s = cluster.session(Some(&a.get("db"))).await.expect("session");
    let workload = a.get("workload");
    let rows = a.num("rows", 100_000);
    let mut keys = Keys(0x9E37_79B9_7F4A_7C15 ^ (t + 1));
    let mut tally = Tally::default();
    let stmt = match workload.as_str() {
        "point" => Some(s.prepare(POINT).await.expect("prepare")),
        "insert" => Some(s.prepare(INSERT).await.expect("prepare")),
        "update" => Some(s.prepare(UPDATE).await.expect("prepare")),
        _ => None,
    };
    let mut seq = 0u64;
    let run = a.num("run", 0);
    while !stop.load(Ordering::Relaxed) {
        let t0 = Instant::now();
        let read = match workload.as_str() {
            "point" | "update" => s
                .execute(
                    stmt.as_ref().unwrap(),
                    &[Value::Int(i64::try_from(keys.next(rows)).unwrap())],
                )
                .await
                .map(|r| r.rows.len() as u64),
            "insert" => {
                seq += 1;
                let id = i64::try_from(run * 1_000_000_000_000 + t * 1_000_000_000 + seq).unwrap();
                s.execute(
                    stmt.as_ref().unwrap(),
                    &[Value::Int(id), Value::Text(format!("w{id}"))],
                )
                .await
                .map(|_| 0)
            }
            "scan" => s.query(SCAN).await.map(|r| r.rows.len() as u64),
            w => panic!("unknown workload {w}"),
        };
        let n = read.unwrap_or_else(|e| panic!("cluster {workload}: {e}"));
        if t0 >= warm {
            tally.lat_us.push(us(t0.elapsed()));
            tally.rows += n;
        }
    }
    tally
}

async fn mysql_thread(a: Arc<Args>, t: u64, warm: Instant, stop: Arc<AtomicBool>) -> Tally {
    let db = a.get("db");
    let mut c = mysql_async::Conn::new(mysql_opts(
        &a.get("addr"),
        &a.get("user"),
        &a.get("password"),
        Some(&db),
    ))
    .await
    .expect("mysql login");
    let workload = a.get("workload");
    let rows = a.num("rows", 100_000);
    let mut keys = Keys(0x9E37_79B9_7F4A_7C15 ^ (t + 1));
    let mut tally = Tally::default();
    let stmt = match workload.as_str() {
        "point" => Some(c.prep(POINT).await.expect("prepare")),
        "insert" => Some(c.prep(INSERT).await.expect("prepare")),
        "update" => Some(c.prep(UPDATE).await.expect("prepare")),
        _ => None,
    };
    let mut seq = 0u64;
    // Distinct insert keys per invocation (`--run`), thread and operation.
    let run = a.num("run", 0);
    while !stop.load(Ordering::Relaxed) {
        let t0 = Instant::now();
        let n: u64 = match workload.as_str() {
            "point" => {
                let k = keys.next(rows);
                let r: Vec<mysql_async::Row> =
                    c.exec(stmt.as_ref().unwrap(), (k,)).await.expect("point");
                r.len() as u64
            }
            "insert" => {
                seq += 1;
                let id = run * 1_000_000_000_000 + t * 1_000_000_000 + seq;
                c.exec_drop(stmt.as_ref().unwrap(), (id, format!("w{id}")))
                    .await
                    .expect("insert");
                0
            }
            "update" => {
                let k = keys.next(rows);
                c.exec_drop(stmt.as_ref().unwrap(), (k,))
                    .await
                    .expect("update");
                0
            }
            "scan" => {
                let r: Vec<mysql_async::Row> = c.query(SCAN).await.expect("scan");
                r.len() as u64
            }
            "ping" => {
                c.ping().await.expect("ping");
                0
            }
            "pointq" => {
                let r: Vec<mysql_async::Row> = c
                    .query(format!(
                        "SELECT v FROM bench WHERE id = {}",
                        keys.next(rows)
                    ))
                    .await
                    .expect("pointq");
                r.len() as u64
            }
            w => panic!("unknown workload {w}"),
        };
        if t0 >= warm {
            tally.lat_us.push(us(t0.elapsed()));
            tally.rows += n;
        }
    }
    tally
}

/// The `permille`th per-mille value of `sorted`.
fn pct(sorted: &[u32], permille: usize) -> u32 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[((sorted.len() - 1) * permille / 1000).min(sorted.len() - 1)]
}

fn main() {
    let a = Arc::new(Args::parse());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    if a.has("setup") {
        rt.block_on(setup(&a));
        return;
    }
    let side = a.get("side");
    let threads = a.num("threads", 64);
    let seconds = a.num("seconds", 20);
    let warmup = a.num("warmup", 3);
    let mut sockets = String::new();
    let r = rt.block_on(async {
        let cluster = if side == "cluster" {
            let opts = ClusterOptions {
                max_sockets_per_node: usize::try_from(a.num("max-sockets", 1)).unwrap(),
                ..ClusterOptions::default()
            };
            Some(
                Cluster::connect(&native_cfg(&a), opts)
                    .await
                    .expect("cluster"),
            )
        } else {
            None
        };
        let start = Instant::now();
        let warm = start + Duration::from_secs(warmup);
        let stop = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for t in 0..threads {
            let (a, stop) = (Arc::clone(&a), Arc::clone(&stop));
            let native = side == "native";
            let cluster = cluster.clone();
            tasks.push(tokio::spawn(async move {
                if let Some(c) = cluster {
                    cluster_thread(a, c, t, warm, stop).await
                } else if native {
                    native_thread(a, t, warm, stop).await
                } else {
                    mysql_thread(a, t, warm, stop).await
                }
            }));
        }
        tokio::time::sleep(Duration::from_secs(warmup + seconds)).await;
        stop.store(true, Ordering::Relaxed);
        let mut all = Tally::default();
        for t in tasks {
            let x = t.await.expect("thread");
            all.lat_us.extend(x.lat_us);
            all.rows += x.rows;
        }
        if let Some(c) = &cluster {
            sockets = format!(
                " sockets={} leader={}",
                c.sockets().len(),
                c.layout().leader
            );
        }
        (all, seconds)
    });
    let (mut all, secs) = r;
    all.lat_us.sort_unstable();
    let ops = all.lat_us.len() as u64;
    let workload = a.get("workload");
    let per_s = if workload == "scan" {
        all.rows as f64 / secs as f64
    } else {
        ops as f64 / secs as f64
    };
    println!(
        "side={} workload={workload} threads={threads} ops={ops} rows={} per_s={per_s:.1} p50_us={} p99_us={}{sockets}",
        a.get("side"),
        all.rows,
        pct(&all.lat_us, 500),
        pct(&all.lat_us, 990)
    );
}
