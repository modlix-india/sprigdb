//! Elle list-append against a running SprigDB stack's SQL on engine
//! databases: concurrent transactions at SERIALIZABLE and REPEATABLE READ,
//! their history checked by Elle (`elle-cli`). The isolation gate of the
//! engine's lock table (SE823) and of every Raft or apply change since
//! (P10b, SE1100, SE1104): run it on the binary before and after a change.
//!
//! Run it with `tools/live/run.sh elle`: it builds the `sprigdb-elle:dev`
//! image if missing, starts a three-gateway stack (`tools/live/stack.sh up
//! 3`, placement on, tenant `elle`) and runs this test once on gateway 1's
//! MariaDB port (SERIALIZABLE and REPEATABLE READ must both pass) and once on
//! its MySQL port (SERIALIZABLE must pass; MySQL's REPEATABLE READ is not
//! snapshot isolation, on SprigDB as on MySQL, so its verdict is printed
//! only). By hand, against any stack:
//!
//! ```text
//! cargo build -p sprigdb -p sprigctl            # or a release build in SPRIG_LIVE_BIN
//! docker build -t sprigdb-elle:dev deploy/compose/elle
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 3
//! tools/live/stack.sh tenant elle elle-pw-1
//! SPRIG_TEST_ELLE=1 SPRIG_TEST_ELLE_RR_SI=1 \
//!   SPRIG_TEST_ELLE_URL="mysql://elle.app:elle-pw-1@127.0.0.1:$(tools/live/stack.sh port 1 mariadb)" \
//!   cargo test -p sprig-testkit --test elle_engine -- --ignored --nocapture
//! ```
//!
//! | Variable | Holds | Default |
//! |---|---|---|
//! | `SPRIG_TEST_ELLE_URL` | `mysql://user:pass@host:port` of a gateway's MySQL or MariaDB port | required |
//! | `SPRIG_TEST_ELLE` | how to run elle-cli (as in `faults_live.rs`): `1` for the `sprigdb-elle:dev` image, an image, or a `.jar` | required |
//! | `SPRIG_TEST_ELLE_RR_SI` | `1`: REPEATABLE READ must be valid snapshot isolation too (the MariaDB port) | off |
//! | `SPRIG_TEST_ELLE_PROCS` | concurrent clients | 16 |
//! | `SPRIG_TEST_ELLE_TXNS` | transactions per client | 150 |
//! | `SPRIG_TEST_ELLE_SEEDS` | runs per isolation level (seeds 1..=N) | 3 |
//!
//! Prints one `ELLE <level> seed <n>: valid ...` line per run. Each run
//! uses a database of its own (`elle_<level>_<seed>`), dropped afterwards.
//! Landed from n-perf2's `p6_elle_engine.rs` (lead-guard, SE1106).
//!
//! **Across shards** (N2 M12's gate, SE1614): `elle_list_append_over_spread_shards`,
//! run by `tools/live/run.sh elle-sharded`, does the same over a table split
//! four ways whose shard leaders are spread over the three gateways
//! (`SPRIGDB_ENGINE_SHARD_LEADERS=spread`), with `replication.global_snapshot`
//! on and the gateways' clocks -200, 0 and +200 ms off (the test clock
//! offset, SE1606), so snapshot reads go to shards led on nodes with other
//! clocks (`UnitPeer`, uncertainty restarts). Each run creates its table with
//! every key present (an empty list), splits it (`/admin/v1/engine/shards:split`,
//! `largest`, on whichever gateway takes it), waits for the job to retire and
//! the shard leaders to sit on at least two gateways, then runs the workload.
//! It reads, besides the variables above:
//!
//! | Variable | Holds | Default |
//! |---|---|---|
//! | `SPRIG_TEST_ELLE_HTTP` | the gateways' HTTP admin addresses, `host:port` comma-separated | required |
//! | `SPRIG_TEST_ELLE_TENANT_ID` | the tenant's id | required |
//! | `SPRIG_TEST_ELLE_METRICS` | the gateways' metrics addresses (readyz), comma-separated | none: no counts |
//! | `SPRIG_TEST_ELLE_KEYS` | keys (rows) | 16 |
//! | `SPRIG_TEST_ELLE_WAYS` | shards the table splits into | 4 |
//! | `SPRIG_TEST_ELLE_EXPECT_REMOTE` | `1`: at least one read served by another gateway's `UnitPeer` | off |
//!
//! Each run also prints the shard leaders and the `UnitPeer` reads,
//! uncertainty restarts and 1213s counted meanwhile.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use sprig_testkit::faults::elle::{ElleCli, ElleModel, ListAppendOpts, list_append};
use sprig_testkit::faults::history::OpKind;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Runs `sql` on a fresh connection, reconnecting on errors such as 39502
/// (the tenant moved to another node: reconnect), up to 10 times.
async fn admin(url: &str, sql: &str) {
    admin_tries(url, sql, 10).await;
}

/// [`admin`] with `tries` attempts, 0.5 s apart.
async fn admin_tries(url: &str, sql: &str, tries: u32) {
    let mut last = None;
    for _ in 0..tries {
        let opts =
            mysql_async::OptsBuilder::from_opts(mysql_async::Opts::from_url(url).expect("url"))
                .prefer_socket(false);
        match mysql_async::Conn::new(opts).await {
            Ok(mut c) => match c.query_drop(sql).await {
                Ok(()) => {
                    let _ = c.disconnect().await;
                    return;
                }
                Err(e) => last = Some(e.to_string()),
            },
            Err(e) => last = Some(e.to_string()),
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    panic!("{sql}: {last:?}");
}

fn env_u32(name: &str, default: u32) -> u32 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[ignore = "live: needs SPRIG_TEST_ELLE_URL and SPRIG_TEST_ELLE; tools/live/run.sh elle"]
#[tokio::test(flavor = "multi_thread")]
async fn elle_list_append_on_a_sprigdb_stack() {
    let url = std::env::var("SPRIG_TEST_ELLE_URL").expect("SPRIG_TEST_ELLE_URL");
    let elle = ElleCli::from_env().expect("SPRIG_TEST_ELLE");
    let rr_si = std::env::var("SPRIG_TEST_ELLE_RR_SI").is_ok_and(|v| v == "1");
    let (procs, txns, seeds) = (
        env_u32("SPRIG_TEST_ELLE_PROCS", 16),
        env_u32("SPRIG_TEST_ELLE_TXNS", 150),
        env_u32("SPRIG_TEST_ELLE_SEEDS", 3),
    );
    let mut bad = Vec::new();
    for (iso, models, must) in [
        ("SERIALIZABLE", &["serializable"][..], true),
        ("REPEATABLE READ", &["snapshot-isolation"][..], rr_si),
    ] {
        for seed in 1..=u64::from(seeds) {
            let schema = format!("elle_{}_{seed}", iso.replace(' ', "_").to_lowercase());
            admin(&url, &format!("DROP DATABASE IF EXISTS `{schema}`")).await;
            admin(&url, &format!("CREATE DATABASE `{schema}`")).await;
            let o = ListAppendOpts {
                processes: procs,
                txns,
                keys: 8,
                max_ops: 4,
                isolation: iso,
                seed,
            };
            let history = list_append(&url, &schema, &o).await.expect("workload");
            let records = history.records();
            let oks = records.iter().filter(|r| r.kind == OpKind::Ok).count();
            let fails = records.iter().filter(|r| r.kind == OpKind::Fail).count();
            let v = elle
                .check(&records, ElleModel::ListAppend, models)
                .expect("elle");
            println!(
                "ELLE {iso} seed {seed}: valid {:?} ok {oks} fail {fails} anomalies {:?}",
                v.valid, v.anomalies
            );
            if must && v.valid != Some(true) {
                bad.push(format!("{iso} seed {seed}: {}", v.detail));
            }
            admin(&url, &format!("DROP DATABASE IF EXISTS `{schema}`")).await;
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// One HTTP/1.0 request to a gateway's admin or metrics address: the status
/// and the body (0 and "" when it doesn't answer within 10 s).
async fn http(addr: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, String) {
    let ten = Duration::from_secs(10);
    let Ok(Ok(mut s)) = tokio::time::timeout(ten, tokio::net::TcpStream::connect(addr)).await
    else {
        return (0, String::new());
    };
    let b = body.map(ToString::to_string).unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{b}",
        b.len()
    );
    let mut out = Vec::new();
    let done = tokio::time::timeout(ten, async {
        s.write_all(req.as_bytes()).await?;
        s.read_to_end(&mut out).await
    })
    .await;
    if !matches!(done, Ok(Ok(_))) {
        return (0, String::new());
    }
    let text = String::from_utf8_lossy(&out);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, body.to_owned())
}

async fn http_json(addr: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let (st, b) = http(addr, method, path, body).await;
    (st, serde_json::from_str(&b).unwrap_or(Value::Null))
}

/// The sum of `metric`'s samples whose labels contain `label`, per gateway
/// (0 where absent or unreachable).
async fn metric(addrs: &[String], metric: &str, label: &str) -> Vec<f64> {
    let mut out = Vec::new();
    for a in addrs {
        let (_, text) = http(a, "GET", "/metrics", None).await;
        out.push(
            text.lines()
                .filter(|l| l.starts_with(metric) && l.contains(label))
                .filter_map(|l| l.rsplit_once(' ').and_then(|(_, v)| v.parse::<f64>().ok()))
                .sum(),
        );
    }
    out
}

/// `UnitPeer` reads served, uncertainty restarts and 1213s, summed over the
/// gateways.
async fn counts(addrs: &[String]) -> [f64; 3] {
    [
        metric(addrs, "sprig_unit_peer_reads_total", "outcome=\"rows\"")
            .await
            .iter()
            .sum(),
        metric(addrs, "sprig_snapshot_uncertainty_restarts_total", "")
            .await
            .iter()
            .sum(),
        metric(addrs, "sprig_snapshot_uncertainty_aborts_total", "")
            .await
            .iter()
            .sum(),
    ]
}

/// Which gateway (1-based, in `http`'s order) leads each of `units`.
async fn leaders(http: &[String], units: &BTreeSet<u64>) -> BTreeMap<u64, usize> {
    let mut out = BTreeMap::new();
    for (i, a) in http.iter().enumerate() {
        let (_, v) = http_json(a, "GET", "/admin/v1/engine/units", None).await;
        for u in v["units"].as_array().into_iter().flatten() {
            if let Some(id) = u["unit"].as_u64()
                && units.contains(&id)
                && u["leading"].as_bool() == Some(true)
            {
                out.insert(id, i + 1);
            }
        }
    }
    out
}

/// Splits the tenant's largest unsharded table `ways` ways on whichever
/// gateway takes it (its home), waits for the job to retire and for the
/// shards to be led on at least two gateways (stable for 2 s); answers the
/// shard units' leaders.
async fn split_spread(http: &[String], tenant: u64, ways: u64) -> BTreeMap<u64, usize> {
    let t0 = Instant::now();
    let body = json!({"tenant": tenant, "object": "largest", "ways": ways});
    let mut refusal = String::new();
    let (home, v) = 'split: loop {
        for (i, a) in http.iter().enumerate() {
            let (st, v) = http_json(a, "POST", "/admin/v1/engine/shards:split", Some(&body)).await;
            if st == 200 {
                break 'split (i, v);
            }
            refusal = format!("gateway {}: {st} {v}", i + 1);
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "no gateway took the split: {refusal}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let job = v["job"].as_u64().expect("split job");
    let units: BTreeSet<u64> = v["targets"]
        .as_array()
        .expect("split targets")
        .iter()
        .filter_map(|t| t["shard"].as_u64().and_then(|s| u32::try_from(s).ok()))
        .map(|s| {
            sprig_engine::shards::shard_unit(tenant, s)
                .expect("shard unit")
                .0
        })
        .collect();
    let jobs_of = json!({"tenant": tenant});
    loop {
        let (_, l) = http_json(
            &http[home],
            "POST",
            "/admin/v1/engine/shards:list",
            Some(&jobs_of),
        )
        .await;
        if l["jobs"].as_array().is_some_and(|a| {
            a.iter()
                .any(|j| j["job"].as_u64() == Some(job) && j["phase"] == "retired")
        }) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(600),
            "split job {job} didn't retire: {l}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let cut = Instant::now();
    loop {
        let seen = leaders(http, &units).await;
        let nodes: BTreeSet<usize> = seen.values().copied().collect();
        if seen.len() == units.len() && nodes.len() >= 2 {
            tokio::time::sleep(Duration::from_secs(2)).await;
            if leaders(http, &units).await == seen {
                return seen;
            }
        }
        assert!(
            cut.elapsed() < Duration::from_secs(120),
            "the shards' leaders didn't spread over two gateways: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// A fresh database `schema` with list-append's table holding every key
/// with an empty list, so the split has rows to place. Each statement
/// outlasts a leader pause and the election after it.
async fn make_table(url: &str, schema: &str, keys: u32) {
    admin_tries(url, &format!("DROP DATABASE IF EXISTS `{schema}`"), 120).await;
    admin_tries(url, &format!("CREATE DATABASE `{schema}`"), 120).await;
    admin_tries(
        url,
        &format!(
            "CREATE TABLE IF NOT EXISTS `{schema}`.la (k INT PRIMARY KEY, v TEXT NOT NULL) \
             ENGINE=InnoDB"
        ),
        120,
    )
    .await;
    let rows: Vec<String> = (0..keys).map(|k| format!("({k}, '')")).collect();
    admin_tries(
        url,
        &format!(
            "INSERT INTO `{schema}`.la (k, v) VALUES {}",
            rows.join(", ")
        ),
        120,
    )
    .await;
}

fn env_list(name: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

#[ignore = "live: needs SPRIG_TEST_ELLE_URL, SPRIG_TEST_ELLE, SPRIG_TEST_ELLE_HTTP and \
            SPRIG_TEST_ELLE_TENANT_ID; tools/live/run.sh elle-sharded"]
#[tokio::test(flavor = "multi_thread")]
async fn elle_list_append_over_spread_shards() {
    let url = std::env::var("SPRIG_TEST_ELLE_URL").expect("SPRIG_TEST_ELLE_URL");
    let elle = ElleCli::from_env().expect("SPRIG_TEST_ELLE");
    let rr_si = std::env::var("SPRIG_TEST_ELLE_RR_SI").is_ok_and(|v| v == "1");
    let http = env_list("SPRIG_TEST_ELLE_HTTP");
    assert!(
        http.len() >= 2,
        "SPRIG_TEST_ELLE_HTTP: the gateways' HTTP addresses"
    );
    let metrics = env_list("SPRIG_TEST_ELLE_METRICS");
    let tenant: u64 = std::env::var("SPRIG_TEST_ELLE_TENANT_ID")
        .ok()
        .and_then(|v| v.parse().ok())
        .expect("SPRIG_TEST_ELLE_TENANT_ID");
    let (procs, txns, seeds, keys, ways) = (
        env_u32("SPRIG_TEST_ELLE_PROCS", 16),
        env_u32("SPRIG_TEST_ELLE_TXNS", 150),
        env_u32("SPRIG_TEST_ELLE_SEEDS", 3),
        env_u32("SPRIG_TEST_ELLE_KEYS", 16),
        env_u32("SPRIG_TEST_ELLE_WAYS", 4),
    );
    for a in &http {
        let (_, v) = http_json(a, "GET", "/admin/v1/engine/units", None).await;
        assert_eq!(
            v["shard_leaders"], "spread",
            "{a}: start the gateways with SPRIGDB_ENGINE_SHARD_LEADERS=spread"
        );
    }
    if !metrics.is_empty() {
        println!(
            "clock offsets seen by each gateway (s): {:?}",
            metric(&metrics, "sprig_node_clock_offset_seconds", "").await
        );
    }
    let start = counts(&metrics).await;
    let mut bad = Vec::new();
    for (iso, models, must) in [
        ("SERIALIZABLE", &["serializable"][..], true),
        ("REPEATABLE READ", &["snapshot-isolation"][..], rr_si),
    ] {
        for seed in 1..=u64::from(seeds) {
            let schema = format!("elle_sh_{}_{seed}", iso.replace(' ', "_").to_lowercase());
            make_table(&url, &schema, keys).await;
            let led = split_spread(&http, tenant, u64::from(ways)).await;
            println!(
                "ELLE-SHARDED {iso} seed {seed}: {} shards, leaders {led:?}",
                led.len()
            );
            let before = counts(&metrics).await;
            let o = ListAppendOpts {
                processes: procs,
                txns,
                keys: i64::from(keys),
                max_ops: 4,
                isolation: iso,
                seed,
            };
            let history = list_append(&url, &schema, &o).await.expect("workload");
            let records = history.records();
            let count = |k: OpKind| records.iter().filter(|r| r.kind == k).count();
            let (oks, fails, infos) = (count(OpKind::Ok), count(OpKind::Fail), count(OpKind::Info));
            let v = elle
                .check(&records, ElleModel::ListAppend, models)
                .expect("elle");
            let after = counts(&metrics).await;
            println!(
                "ELLE {iso} seed {seed} (sharded): valid {:?} ok {oks} fail {fails} info {infos} \
                 anomalies {:?}; UnitPeer reads {}, uncertainty restarts {}, 1213s {}",
                v.valid,
                v.anomalies,
                after[0] - before[0],
                after[1] - before[1],
                after[2] - before[2]
            );
            if must && v.valid != Some(true) {
                bad.push(format!("{iso} seed {seed}: {}", v.detail));
            }
            admin_tries(&url, &format!("DROP DATABASE IF EXISTS `{schema}`"), 120).await;
        }
    }
    let end = counts(&metrics).await;
    println!(
        "ELLE-SHARDED totals: UnitPeer reads {}, uncertainty restarts {}, 1213s {}",
        end[0] - start[0],
        end[1] - start[1],
        end[2] - start[2]
    );
    if std::env::var("SPRIG_TEST_ELLE_EXPECT_REMOTE").is_ok_and(|v| v == "1") {
        assert!(
            end[0] > start[0],
            "no snapshot read reached another gateway's UnitPeer"
        );
    }
    assert!(bad.is_empty(), "{bad:#?}");
}
