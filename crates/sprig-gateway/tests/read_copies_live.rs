//! SE2180: a new read copy serves its tenant's reads. On four replicated
//! gateways with placement on (balancer off, so only the test changes
//! placement), the tenant's unit lives on three voters; the test sets
//! `placement.read_copies = 1`, so the unit's leader lists the fourth node
//! as a learner and adds it to the group. From then on, reader sessions
//! (`<db>@replica`) on that node's gateway:
//!
//! - never fail (a login lands there only once the copy can serve; before,
//!   it goes to another copy);
//! - are served on that node itself within 5 s of the descriptor listing
//!   it (its `sprig_unit_follower_reads_total` rises).
//!
//! Before SE2180 such a node answered 39110 ("no leader reachable
//! lately") to the tenant's catalog reads for about a minute.
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test read_copies_live -- --ignored --nocapture
//! ```
//!
//! Works in the database `rcp_db`, dropped at the start and kept at the
//! end for inspection; sets the tenant's `placement.read_copies` back to 0
//! at the end.
//!
//! SE2186/SE2187 (readcopy2): a read copy holds the units that follow its
//! tenant too, and serves Kafka. `a_read_copy_holds_split_tables_and_streams`
//! (same stack): a table split four ways and a stream of eight partitions
//! (its partition groups follow the tenant) are written through gateway 1;
//! once the read copy is listed, reader sessions on its node count every
//! row and every record (before, the split table answered 39110 "holds no
//! copy" there and the stream read as empty), the node holds a replica of
//! each of the tenant's units its voters hold, a Kafka client that logs in
//! there is served there (before, it was handed to the tenant's leader) and
//! produces and fetches every partition, and with `placement.read_copies`
//! back at 0 the node holds none of the tenant's units. Works in `rcs_db`.
//!
//! `a_partition_group_led_on_a_read_copy_takes_produces` needs groups
//! placed on their own (SE1652; skipped otherwise), 4 gateways:
//!
//! ```sh
//! export SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own SPRIGDB_ENGINE_STREAM_GROUPS=4
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 4   # then as above
//! ```
//!
//! Group 0 moves to the node outside the tenant's voters and is homed
//! there; while that node holds no copy of the tenant, a tenant voter leads
//! it. Once the tenant has a read copy there, the group is led there
//! (SE2188) and takes produces within 10 s; with the read copy gone again,
//! a tenant voter leads it and takes produces. Every record reads back
//! once, in order. Works in `rcg_db`.
//!
//! `a_reader_session_reads_split_tables_on_its_read_copy` (4 gateways,
//! groups placed with the tenant, `replication.global_snapshot` on as by
//! default): reader sessions on the read copy's node read the split tables
//! on that node's shard copies (no remote read), an exact read right after
//! an update through gateway 1 sees it, and a bank's total holds there
//! while transfers run (SE2230). With `SPRIGDB_TEST_LINK_DELAY_FILE` set
//! for the stack, it also makes the copy lag (150 ms) and checks the same
//! answers. Works in `rcr_db`.
//!
//! `a_reader_session_sees_new_rows_of_a_shard_led_on_its_node` (SE2645;
//! 3 gateways, spread shard leaders, remote participants for the writes):
//!
//! ```sh
//! SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on \
//!   SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live   # then as above
//! ```
//!
//! A table split four ways; a gateway that leads one of its shard units
//! but not the tenant's unit. 5 rounds of an `UPDATE` of one row of that
//! shard through gateway 1 (it touches that shard unit only), each followed
//! at once by an exact reader read on that gateway (`READ_FROM(follower)`),
//! which must see it, and a bounded one (`@replica`), which must see it
//! within `reads.nearest_max_lag_ms` (5 s) plus 1 s; then, after 30 s with
//! no writes, a reader's sum over the table there equals gateway 1's.
//! Before SE2645 those reads answered the old row: the view stayed at the
//! last version the tenant unit's copy there applied, and the shard led
//! there was read from its store at that view. Works in `rcl_db`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    missing_docs
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use sprig_catalog::units::{self, UnitDescriptor};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use sprig_proto_kafka::client::Client;
use sprig_proto_kafka::messages::*;
use sprig_proto_kafka::protocol::err;
use sprig_proto_kafka::records::{Record, RecordBatch};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const IGNORE: &str = "live: tools/live/stack.sh up 4 with placement on, balancer off, and a tenant";
const DB: &str = "rcp_db";
const ROWS: i64 = 200;
/// From the descriptor listing the read copy to the first read served on
/// it.
const SERVED_WITHIN: Duration = Duration::from_secs(5);
/// How long reader sessions on the read copy's gateway are watched.
const WATCH: Duration = Duration::from_secs(40);

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn base() -> u64 {
    std::env::var("SPRIG_LIVE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(45_000)
}

fn opts(n: u64, db: &str) -> OptsBuilder {
    let addr = var(&format!("SPRIG_LIVE_GW{n}_MYSQL"));
    let (host, port) = addr.rsplit_once(':').unwrap();
    OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name((!db.is_empty()).then_some(db))
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
}

fn code(e: &mysql_async::Error) -> String {
    match e {
        mysql_async::Error::Server(s) => format!("{} {}", s.code, s.message),
        other => other.to_string(),
    }
}

/// Runs `q` through gateway `n` (an ordinary session), retrying while the
/// cluster settles.
async fn sql(n: u64, db: &str, q: &str) {
    let t0 = Instant::now();
    loop {
        let r = match Conn::new(opts(n, db)).await {
            Ok(mut c) => c.query_drop(q).await,
            Err(e) => Err(e),
        };
        match r {
            Ok(()) => return,
            Err(e) => {
                assert!(t0.elapsed() < Duration::from_secs(60), "{q}: {}", code(&e));
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    }
}

/// One reader session's read on gateway `n`: a fresh login (a login is
/// where the gateway decides which copy serves it) and a count.
async fn reader_count(n: u64) -> Result<i64, String> {
    let mut c = Conn::new(opts(n, &format!("{DB}@replica")))
        .await
        .map_err(|e| code(&e))?;
    let r: Option<i64> = c
        .query_first("SELECT COUNT(*) FROM t")
        .await
        .map_err(|e| code(&e))?;
    let _ = c.disconnect().await;
    r.ok_or_else(|| "no row".to_owned())
}

async fn http_text(addr: &str, path: &str) -> String {
    let Ok(mut s) = tokio::net::TcpStream::connect(addr).await else {
        return String::new();
    };
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    text.split_once("\r\n\r\n")
        .map_or_else(String::new, |(_, b)| b.to_owned())
}

/// `metric`'s value on gateway `n`, summed over its label sets (0 when it
/// isn't recorded).
async fn metric(n: u64, metric: &str) -> f64 {
    let text = http_text(&format!("127.0.0.1:{}", base() + 90 + n), "/metrics").await;
    let mut sum = 0.0;
    for l in text.lines() {
        let Some((name, v)) = l.rsplit_once(' ') else {
            continue;
        };
        if name == metric || name.starts_with(&format!("{metric}{{")) {
            sum += v.parse::<f64>().unwrap_or(0.0);
        }
    }
    sum
}

async fn served_on(n: u64) -> f64 {
    metric(n, "sprig_unit_follower_reads_total").await
}

fn sprigctl(args: &[&str]) {
    let cmd = var("SPRIG_LIVE_SPRIGCTL");
    let mut parts = cmd.split_whitespace();
    let bin = parts.next().unwrap();
    let out = std::process::Command::new(bin)
        .args(parts)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "sprigctl {args:?}: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4 with placement on, balancer off, and a tenant"]
async fn a_new_read_copy_serves_reader_sessions_at_once() {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(global.as_ref(), &name).await;

    // The tenant's data, written through its leader.
    sql(1, "", &format!("DROP DATABASE IF EXISTS {DB}")).await;
    sql(1, "", &format!("CREATE DATABASE {DB}")).await;
    sql(1, DB, "CREATE TABLE t (id INT PRIMARY KEY, v INT)").await;
    let values: Vec<String> = (0..ROWS).map(|i| format!("({i}, {i})")).collect();
    sql(1, DB, &format!("INSERT INTO t VALUES {}", values.join(","))).await;

    let d = units::read(dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("a descriptor");
    assert!(
        d.learners.is_empty(),
        "the tenant has read copies already: {d:?}"
    );
    let spare = (1..=4u64)
        .find(|n| !d.voters.contains(n))
        .expect("a node outside the tenant's voters");
    println!(
        "tenant {tenant}: voters {:?}, read copy to come on node {spare}",
        d.voters
    );

    // Reader sessions on the spare node before: served by another copy.
    assert_eq!(reader_count(spare).await, Ok(ROWS));
    let before = served_on(spare).await;

    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "1",
        "--reason",
        "test: SE2180",
    ]);
    let t0 = Instant::now();
    loop {
        let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
        if d.learners.contains(&spare) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "the descriptor never listed node {spare} as a read copy: {d:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let listed = Instant::now();
    println!(
        "descriptor lists node {spare} as a read copy after {:?}",
        listed - t0
    );

    // Reader logins on the spare node, ten a second: none may fail, and
    // the node itself serves them soon.
    let mut errors: Vec<String> = Vec::new();
    let mut first_served: Option<Duration> = None;
    let mut reads = 0u32;
    while listed.elapsed() < WATCH {
        match reader_count(spare).await {
            Ok(n) if n == ROWS => {}
            Ok(n) => errors.push(format!("{:?}: counted {n}", listed.elapsed())),
            Err(e) => errors.push(format!("{:?}: {e}", listed.elapsed())),
        }
        reads += 1;
        if first_served.is_none() && served_on(spare).await > before {
            first_served = Some(listed.elapsed());
            println!(
                "node {spare} served its first read {:?} after the descriptor listed it",
                listed.elapsed()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!(
        "{reads} reader logins on node {spare} over {WATCH:?}: {} failed; first served there after {first_served:?}",
        errors.len()
    );
    for e in errors.iter().take(20) {
        println!("  {e}");
    }

    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "0",
        "--reason",
        "test: SE2180 done",
    ]);

    assert!(
        errors.is_empty(),
        "{} of {reads} reader logins on the read copy failed; first: {:?}",
        errors.len(),
        errors.first()
    );
    let served =
        first_served.unwrap_or_else(|| panic!("node {spare} never served a read in {WATCH:?}"));
    assert!(
        served <= SERVED_WITHIN,
        "node {spare} served its first read only {served:?} after it was listed"
    );
}

// ---- SE2186/SE2187/SE2188 (readcopy2) ------------------------------------

const DB2: &str = "rcs_db";
const DB3: &str = "rcg_db";
const SPLIT_ROWS: i64 = 400;
/// The sum of `v` over the split table's rows (0 to 399).
const SPLIT_SUM: i64 = SPLIT_ROWS * (SPLIT_ROWS - 1) / 2;
const PARTS: i32 = 8;
const PER: usize = 50;
/// From the descriptor listing the read copy to a reader there counting
/// every row of the split table and every record of the stream.
const FULL_WITHIN: Duration = Duration::from_secs(10);

fn groups_own() -> bool {
    std::env::var("SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT").is_ok_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "own" | "on" | "true"
        )
    })
}

async fn stores() -> (Arc<dyn MetaStore>, Arc<dyn MetaStore>) {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    (global, dc)
}

/// The tenant's unit, its partition groups and its shard units.
fn tenants_unit(tenant: u64, u: u64) -> bool {
    u == tenant
        || sprig_engine::shards::shard_of_unit(sprig_engine::UnitId(u))
            .is_some_and(|(t, _)| t == tenant)
        || sprig_streams::seg::group_of_unit(u).is_some_and(|(t, _)| t == tenant)
}

/// The units of `tenant` gateway `n` holds a replica of (its Admin API's
/// unit list), `None` when it doesn't answer.
async fn units_on(n: u64, tenant: u64) -> Option<BTreeSet<u64>> {
    let addr = format!("127.0.0.1:{}", base() + 100 * n + 1);
    let mut s = tokio::net::TcpStream::connect(&addr).await.ok()?;
    let req = format!("GET /admin/v1/engine/units HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    s.write_all(req.as_bytes()).await.ok()?;
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let (head, body) = text.split_once("\r\n\r\n")?;
    // A chunked answer: the JSON lies between the first and last braces.
    let body = if head.to_ascii_lowercase().contains("chunked") {
        let a = body.find('{')?;
        let b = body.rfind('}')?;
        &body[a..=b]
    } else {
        body
    };
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    Some(
        v["units"]
            .as_array()?
            .iter()
            .filter_map(|u| u["unit"].as_u64())
            .filter(|u| tenants_unit(tenant, *u))
            .collect(),
    )
}

/// `metric` on gateway `n` summed over the label sets containing `label`.
async fn metric_with(n: u64, metric: &str, label: &str) -> f64 {
    let text = http_text(&format!("127.0.0.1:{}", base() + 90 + n), "/metrics").await;
    let mut sum = 0.0;
    for l in text.lines() {
        let Some((name, v)) = l.rsplit_once(' ') else {
            continue;
        };
        if name.starts_with(&format!("{metric}{{")) && name.contains(label) {
            sum += v.parse::<f64>().unwrap_or(0.0);
        }
    }
    sum
}

/// Waits until the tenant's descriptor lists no read copy and node
/// `spare` holds none of the tenant's units (a test before may have left
/// one).
async fn no_read_copies(dc: &dyn MetaStore, tenant: u64, name: &str) {
    sprigctl(&["unit", "read-copies", name, "0", "--reason", "test: start"]);
    let t0 = Instant::now();
    loop {
        let d = units::read(dc, tenant).await.unwrap().unwrap();
        if d.learners.is_empty() {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "the tenant keeps its read copies: {d:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// A reader session's answers on gateway `n` (a fresh login): the sum of
/// the split table's `v` (every row read, not a count kept aside) and the
/// stream's records.
async fn reader_counts(n: u64) -> Result<(i64, i64), String> {
    let mut c = Conn::new(opts(n, &format!("{DB2}@replica")))
        .await
        .map_err(|e| code(&e))?;
    let rows: Option<i64> = c
        .query_first("SELECT CAST(SUM(v) AS SIGNED) FROM p")
        .await
        .map_err(|e| format!("split table: {}", code(&e)))?;
    let recs: Option<i64> = c
        .query_first("SELECT COUNT(*) FROM ev")
        .await
        .map_err(|e| format!("stream: {}", code(&e)))?;
    let _ = c.disconnect().await;
    Ok((rows.unwrap_or(-1), recs.unwrap_or(-1)))
}

fn kafka_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_KAFKA"))
}

/// The node whose Kafka listener is at `host:port` (Metadata's broker).
fn node_at(addr: &str) -> Option<u64> {
    let port = addr.rsplit_once(':')?.1;
    (1..=4u64).find(|n| {
        std::env::var(format!("SPRIG_LIVE_GW{n}_KAFKA"))
            .is_ok_and(|k| k.rsplit_once(':').is_some_and(|(_, p)| p == port))
    })
}

type Kc = Client<TcpStream>;

/// A Kafka connection to gateway `n`, logged in as the live user
/// (SCRAM-SHA-256, else PLAIN: the stack's Kafka listener has TLS off).
async fn kafka(n: u64) -> Option<Kc> {
    let (user, pass) = (var("SPRIG_LIVE_USER"), var("SPRIG_LIVE_PASSWORD"));
    let s = TcpStream::connect(kafka_addr(n)).await.ok()?;
    let mut c = Client::new(s, "readcopy2");
    if c.sasl_scram(
        sprig_proto_kafka::sasl::ScramMechanism::Sha256,
        &user,
        &pass,
    )
    .await
    .is_ok()
    {
        return Some(c);
    }
    let s = TcpStream::connect(kafka_addr(n)).await.ok()?;
    let mut c = Client::new(s, "readcopy2");
    c.sasl_plain(&user, &pass).await.ok()?;
    Some(c)
}

/// Each partition's leader, from gateway `via`'s Metadata (partitions
/// without a leader are left out).
async fn leaders(via: u64, topic: &str) -> BTreeMap<i32, u64> {
    let req = MetadataRequest {
        topics: Some(vec![metadata_request::MetadataRequestTopic {
            name: Some(topic.into()),
            ..Default::default()
        }]),
        ..Default::default()
    };
    let Some(mut c) = kafka(via).await else {
        return BTreeMap::new();
    };
    let Ok(m) = c.call::<_, MetadataResponse>(12, &req).await else {
        return BTreeMap::new();
    };
    let brokers: BTreeMap<i32, String> = m
        .brokers
        .iter()
        .map(|b| (b.node_id, format!("{}:{}", b.host, b.port)))
        .collect();
    let mut out = BTreeMap::new();
    for p in m.topics.iter().flat_map(|t| t.partitions.iter()) {
        if p.error_code != 0 || p.leader_id < 0 {
            continue;
        }
        if let Some(n) = brokers.get(&p.leader_id).and_then(|a| node_at(a)) {
            out.insert(p.partition_index, n);
        }
    }
    out
}

fn batch(tag: &str, part: i32, n: usize) -> Vec<u8> {
    RecordBatch {
        last_offset_delta: n as i32 - 1,
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
        records: (0..n)
            .map(|i| Record {
                offset_delta: i as i32,
                value: Some(format!("{tag}-{part}-{i}").into_bytes()),
                ..Record::default()
            })
            .collect(),
        ..RecordBatch::default()
    }
    .to_bytes()
    .unwrap()
}

/// Produces one batch to `part`'s leader as gateway `via`'s Metadata
/// names it (asking again on a retryable answer); the time to the
/// acknowledgement. Each new error is printed with its message.
async fn produce(via: u64, topic: &str, part: i32, records: &[u8]) -> Duration {
    let t0 = Instant::now();
    let mut seen = BTreeSet::new();
    loop {
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "partition {part}: no acknowledgement in 60 s; errors {seen:?}"
        );
        let leader = leaders(via, topic).await.get(&part).copied();
        let answer = match leader {
            None => None,
            Some(n) => match kafka(n).await {
                None => None,
                Some(mut c) => c
                    .call::<_, ProduceResponse>(
                        9,
                        &ProduceRequest {
                            acks: -1,
                            timeout_ms: 10_000,
                            topic_data: vec![produce_request::TopicProduceData {
                                name: topic.into(),
                                partition_data: vec![produce_request::PartitionProduceData {
                                    index: part,
                                    records: Some(records.to_vec()),
                                    ..Default::default()
                                }],
                                ..Default::default()
                            }],
                            ..Default::default()
                        },
                    )
                    .await
                    .ok(),
            },
        };
        let m = match answer {
            Some(r) => {
                let p = &r.responses[0].partition_responses[0];
                if p.error_code == err::NONE {
                    return t0.elapsed();
                }
                format!("{} on node {leader:?}: {:?}", p.error_code, p.error_message)
            }
            None => format!("no answer (leader {leader:?})"),
        };
        if seen.insert(m.clone()) {
            println!(
                "rc2: {:.2} s partition {part}: {m}",
                t0.elapsed().as_secs_f64()
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every record value of `part`, fetched from gateway `n`.
async fn fetch_all(n: u64, topic: &str, part: i32) -> Vec<String> {
    let mut c = kafka(n).await.unwrap();
    let mut out = Vec::new();
    let mut offset = 0;
    loop {
        let r: FetchResponse = c
            .call(
                11,
                &FetchRequest {
                    replica_id: -1,
                    max_wait_ms: 0,
                    min_bytes: 1,
                    max_bytes: 50 << 20,
                    isolation_level: 1,
                    session_epoch: -1,
                    topics: vec![fetch_request::FetchTopic {
                        topic: topic.into(),
                        partitions: vec![fetch_request::FetchPartition {
                            partition: part,
                            current_leader_epoch: -1,
                            fetch_offset: offset,
                            partition_max_bytes: 4 << 20,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let p = &r.responses[0].partitions[0];
        assert_eq!(
            p.error_code, 0,
            "fetch {topic}/{part} at {offset} from gw{n}"
        );
        let got: Vec<(i64, String)> =
            RecordBatch::decode_all(p.records.as_deref().unwrap_or(&[]), 1 << 26, true)
                .unwrap()
                .into_iter()
                .flat_map(|b| {
                    let base = b.base_offset;
                    b.records.into_iter().map(move |r| {
                        (
                            base + i64::from(r.offset_delta),
                            String::from_utf8(r.value.unwrap_or_default()).unwrap(),
                        )
                    })
                })
                .filter(|(o, _)| *o >= offset)
                .collect();
        if got.is_empty() {
            return out;
        }
        offset = got.last().unwrap().0 + 1;
        out.extend(got.into_iter().map(|(_, v)| v));
        if offset >= p.high_watermark {
            return out;
        }
    }
}

/// Every record of `part` from its leader (as gateway `via` names it).
async fn read_back(via: u64, topic: &str, part: i32) -> Vec<String> {
    let t0 = Instant::now();
    loop {
        if let Some(n) = leaders(via, topic).await.get(&part).copied() {
            return fetch_all(n, topic, part).await;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "partition {part}: no leader"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4 with placement on, balancer off, and a tenant"]
async fn a_read_copy_holds_split_tables_and_streams() {
    if groups_own() {
        println!("rc2: skipped: partition groups are placed on their own here");
        return;
    }
    let (global, dc) = stores().await;
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(global.as_ref(), &name).await;
    no_read_copies(dc.as_ref(), tenant, &name).await;

    // A table split four ways, and a stream of eight partitions with 50
    // records in each (SQL publishes), written through gateway 1.
    sql(1, "", &format!("DROP DATABASE IF EXISTS {DB2}")).await;
    sql(1, "", &format!("CREATE DATABASE {DB2}")).await;
    sql(
        1,
        DB2,
        "CREATE TABLE p (id INT PRIMARY KEY, v INT) SHARDS = 4",
    )
    .await;
    for chunk in 0..4 {
        let values: Vec<String> = (chunk * 100..(chunk + 1) * 100)
            .map(|i| format!("({i}, {i})"))
            .collect();
        sql(
            1,
            DB2,
            &format!("INSERT INTO p VALUES {}", values.join(",")),
        )
        .await;
    }
    sql(1, DB2, &format!("CREATE STREAM ev PARTITIONS {PARTS}")).await;
    for part in 0..PARTS {
        let values: Vec<String> = (0..PER)
            .map(|i| format!("('s-{part}-{i}', 's-{part}-{i}', {part})"))
            .collect();
        sql(
            1,
            DB2,
            &format!(
                "INSERT INTO ev (key, value, partition_no) VALUES {}",
                values.join(",")
            ),
        )
        .await;
    }
    let records = i64::from(PARTS) * PER as i64;

    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let spare = (1..=4u64)
        .find(|n| !d.voters.contains(n))
        .expect("a node outside the tenant's voters");
    let voter = d.voters[0];
    // The tenant's units on a voter: its own, the four shards, the groups.
    let t0 = Instant::now();
    let want = loop {
        let w = units_on(voter, tenant).await.unwrap_or_default();
        let shards = w
            .iter()
            .filter(|u| sprig_engine::shards::shard_of_unit(sprig_engine::UnitId(**u)).is_some())
            .count();
        let groups = w
            .iter()
            .filter(|u| sprig_streams::seg::group_of_unit(**u).is_some())
            .count();
        if shards >= 4 && groups >= 1 {
            break w;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "node {voter} holds the tenant's units {w:?} (4 shards and the groups expected)"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    // (A read copy an earlier test left goes within the stale sweep's
    // 10 s.)
    let t0 = Instant::now();
    let before = loop {
        let b = units_on(spare, tenant).await.unwrap_or_default();
        if b.is_empty() || t0.elapsed() > Duration::from_secs(40) {
            break b;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    println!(
        "rc2: tenant {tenant}: voters {:?}; node {voter} holds {want:?}; spare node {spare} holds {before:?}",
        d.voters
    );
    assert!(before.is_empty(), "the spare node holds {before:?} already");
    // Before: reader sessions on the spare node go to another copy (which
    // may apply the last publishes a moment later).
    let t0 = Instant::now();
    loop {
        let r = reader_counts(spare).await;
        if r == Ok((SPLIT_SUM, records)) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "before the read copy: {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let served_before = served_on(spare).await;

    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "1",
        "--reason",
        "test: SE2186",
    ]);
    let t0 = Instant::now();
    loop {
        let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
        if d.learners.contains(&spare) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "the descriptor never listed node {spare} as a read copy: {d:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let listed = Instant::now();

    // Reader sessions on the spare node, five a second for 40 s.
    let mut first_full: Option<Duration> = None;
    let mut holds_all: Option<Duration> = None;
    let mut before_full: Vec<String> = Vec::new();
    let mut after_full: Vec<String> = Vec::new();
    let mut reads = 0u32;
    while listed.elapsed() < WATCH {
        let at = listed.elapsed();
        let r = reader_counts(spare).await;
        reads += 1;
        let full = r == Ok((SPLIT_SUM, records));
        if full && first_full.is_none() && served_on(spare).await > served_before {
            first_full = Some(at);
            println!("rc2: node {spare}: first full answer served there {at:?} after the listing");
        } else if !full {
            let line = format!("{at:?}: {r:?}");
            if first_full.is_some() {
                after_full.push(line);
            } else {
                before_full.push(line);
            }
        }
        if holds_all.is_none() {
            let have = units_on(spare, tenant).await.unwrap_or_default();
            if want.is_subset(&have) {
                holds_all = Some(listed.elapsed());
                println!(
                    "rc2: node {spare} holds {have:?} {:?} after the listing",
                    listed.elapsed()
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    println!(
        "rc2: {reads} reader logins on node {spare} over {WATCH:?}: first full {first_full:?}; \
         {} short or failed before it, {} after",
        before_full.len(),
        after_full.len()
    );
    for e in before_full.iter().take(10) {
        println!("rc2:   before: {e}");
    }
    for e in after_full.iter().take(10) {
        println!("rc2:   after: {e}");
    }

    // Kafka through the read copy's node: served there, not handed on.
    let direct = metric_with(spare, "sprig_node_direct_connections_total", "kafka").await;
    let handed = metric_with(spare, "sprig_node_forwarded_connections_total", "kafka").await;
    let topic = format!("{DB2}.ev");
    let l = leaders(spare, &topic).await;
    let direct_after = metric_with(spare, "sprig_node_direct_connections_total", "kafka").await;
    let handed_after = metric_with(spare, "sprig_node_forwarded_connections_total", "kafka").await;
    println!(
        "rc2: Kafka login on node {spare}: direct {direct} -> {direct_after}, handed on {handed} -> {handed_after}; Metadata {l:?}"
    );
    let mut acked = Vec::new();
    for part in 0..PARTS {
        acked.push(produce(spare, &topic, part, &batch("k", part, PER)).await);
    }
    println!("rc2: Kafka produces (Metadata from node {spare}) acknowledged after {acked:?}");
    for part in 0..PARTS {
        let got = read_back(spare, &topic, part).await;
        let want: Vec<String> = (0..PER)
            .map(|i| format!("s-{part}-{i}"))
            .chain((0..PER).map(|i| format!("k-{part}-{i}")))
            .collect();
        assert_eq!(got, want, "partition {part}");
    }
    // The read copy sees the Kafka records too.
    let t0 = Instant::now();
    loop {
        let r = reader_counts(spare).await;
        if r == Ok((SPLIT_SUM, 2 * records)) {
            println!(
                "rc2: node {spare} counts the Kafka records {:?} after the last ack",
                t0.elapsed()
            );
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "node {spare} counts {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // The read copy goes: its node drops every unit of the tenant.
    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "0",
        "--reason",
        "test: SE2186 done",
    ]);
    let t0 = Instant::now();
    let dropped = loop {
        let have = units_on(spare, tenant).await.unwrap_or_default();
        if have.is_empty() {
            break Some(t0.elapsed());
        }
        if t0.elapsed() > Duration::from_secs(30) {
            println!("rc2: node {spare} still holds {have:?} 30 s after read_copies = 0");
            break None;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    println!("rc2: node {spare} dropped the tenant's units after {dropped:?}");

    let first = first_full
        .unwrap_or_else(|| panic!("node {spare} never answered in full: {before_full:?}"));
    assert!(
        first <= FULL_WITHIN,
        "first full answer on node {spare} after {first:?}"
    );
    assert!(
        after_full.is_empty(),
        "short or failed reads after the first full one: {after_full:?}"
    );
    assert!(
        holds_all.is_some(),
        "node {spare} never held all of {want:?}"
    );
    assert!(
        direct_after > direct && handed_after <= handed,
        "the Kafka login on node {spare} was handed on"
    );
    assert!(dropped.is_some(), "node {spare} kept the tenant's units");
}

/// Waits (300 s) until `f` holds for the unit's own descriptor.
async fn wait_desc(
    dc: &dyn MetaStore,
    tenant: u64,
    unit: u64,
    what: &str,
    f: impl Fn(Option<&UnitDescriptor>) -> bool,
) -> Option<UnitDescriptor> {
    let t0 = Instant::now();
    loop {
        let d = units::read_unit(dc, tenant, unit).await.unwrap();
        if f(d.as_ref()) {
            return d;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(300),
            "unit {unit}: {what}: {d:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Waits (120 s) until at least three gateways' Metadata name a leader
/// for every partition with `ok(partition, leader)`; the last answer.
async fn agreed(topic: &str, what: &str, ok: impl Fn(i32, u64) -> bool) -> BTreeMap<i32, u64> {
    let t0 = Instant::now();
    loop {
        let mut agree = true;
        let mut answered = 0;
        let mut last = BTreeMap::new();
        for via in 1..=4u64 {
            let l = leaders(via, topic).await;
            if l.is_empty() {
                continue;
            }
            answered += 1;
            agree &= (0..PARTS).all(|p| l.get(&p).is_some_and(|n| ok(p, *n)));
            last = l;
        }
        if agree && answered >= 3 {
            return last;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "Metadata: {what}: {last:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4 with placement on, balancer off, SPRIGDB_ENGINE_STREAM_GROUPS=4, SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own, and a tenant"]
async fn a_partition_group_led_on_a_read_copy_takes_produces() {
    if !groups_own() {
        println!("rc2: skipped: needs SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own");
        return;
    }
    let groups = 4u32;
    let (global, dc) = stores().await;
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(global.as_ref(), &name).await;
    no_read_copies(dc.as_ref(), tenant, &name).await;
    let td = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let mut tv = td.voters.clone();
    tv.sort_unstable();
    let spare = (1..=4u64).find(|n| !tv.contains(n)).unwrap();
    println!(
        "rc2: tenant {tenant}: voters {tv:?}, home {}, spare node {spare}",
        td.home
    );

    // A stream of 8 partitions, written over Kafka: groups 0..3 start and
    // get descriptors of their own.
    let topic = format!("{DB3}.ev");
    sql(1, "", &format!("DROP DATABASE IF EXISTS {DB3}")).await;
    sql(1, "", &format!("CREATE DATABASE {DB3}")).await;
    sql(1, DB3, &format!("CREATE STREAM ev PARTITIONS {PARTS}")).await;
    for p in 0..PARTS {
        produce(td.home, &topic, p, &batch("a", p, PER)).await;
    }
    let group = |g: u32| sprig_streams::seg::group_unit(tenant, g);
    let mut own = BTreeMap::new();
    for g in 0..groups {
        let d = wait_desc(
            dc.as_ref(),
            tenant,
            group(g),
            "a descriptor of its own",
            |d| d.is_some(),
        )
        .await
        .unwrap();
        own.insert(g, d);
    }

    // Group 0's replica moves to the spare node, which becomes its home;
    // the spare holds no copy of the tenant, so a tenant voter leads it.
    let g0 = &own[&0];
    let from = g0.voters.iter().copied().find(|v| *v != g0.home).unwrap();
    units::start_move_unit(dc.as_ref(), tenant, group(0), from, spare, "test: SE2188")
        .await
        .unwrap();
    let moved = wait_desc(dc.as_ref(), tenant, group(0), "the move to finish", |d| {
        d.is_some_and(|d| d.moving.is_none() && d.voters.contains(&spare))
    })
    .await
    .unwrap();
    units::set_home_unit(dc.as_ref(), tenant, group(0), spare)
        .await
        .unwrap();
    let led = agreed(&topic, "group 0 led by a tenant voter", |p, n| {
        if (p as u32).is_multiple_of(groups) {
            n != spare && moved.voters.contains(&n) && tv.contains(&n)
        } else {
            n != spare
        }
    })
    .await;
    println!("rc2: group 0 moved {from} -> {spare}, homed there; led by a tenant voter: {led:?}");
    for p in 0..PARTS {
        produce(td.home, &topic, p, &batch("b", p, PER)).await;
    }

    // The tenant gets a read copy on the spare node: group 0 is led there,
    // and takes produces there.
    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "1",
        "--reason",
        "test: SE2188",
    ]);
    wait_desc(
        dc.as_ref(),
        tenant,
        tenant,
        "a read copy on the spare node",
        |d| d.is_some_and(|d| d.learners.contains(&spare)),
    )
    .await;
    let listed = Instant::now();
    let led = agreed(&topic, "group 0 led on the spare node", |p, n| {
        !(p as u32).is_multiple_of(groups) || n == spare
    })
    .await;
    let led_after = listed.elapsed();
    println!(
        "rc2: group 0 led on node {spare} {led_after:?} after the read copy was listed: {led:?}"
    );
    let mut first_ok = None;
    for p in 0..PARTS {
        let took = produce(spare, &topic, p, &batch("c", p, PER)).await;
        if p == 0 {
            first_ok = Some(listed.elapsed());
        }
        println!(
            "rc2: partition {p}: batch c acknowledged in {took:?} ({:?} after the listing)",
            listed.elapsed()
        );
    }

    // The read copy goes: a tenant voter leads group 0 again, and takes
    // produces.
    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "0",
        "--reason",
        "test: SE2188 done",
    ]);
    wait_desc(dc.as_ref(), tenant, tenant, "no read copy", |d| {
        d.is_some_and(|d| d.learners.is_empty())
    })
    .await;
    let gone = Instant::now();
    let led = agreed(&topic, "group 0 led by a tenant voter again", |p, n| {
        !(p as u32).is_multiple_of(groups) || (n != spare && tv.contains(&n))
    })
    .await;
    println!(
        "rc2: read copy gone: group 0 led by a tenant voter {:?} after: {led:?}",
        gone.elapsed()
    );
    for p in 0..PARTS {
        let took = produce(td.home, &topic, p, &batch("d", p, PER)).await;
        println!("rc2: partition {p}: batch d acknowledged in {took:?}");
    }

    // Every record reads back once, in order, from each leader.
    for p in 0..PARTS {
        let got = read_back(td.home, &topic, p).await;
        let want: Vec<String> = ["a", "b", "c", "d"]
            .iter()
            .flat_map(|t| (0..PER).map(move |i| format!("{t}-{p}-{i}")))
            .collect();
        assert_eq!(got, want, "partition {p}");
    }
    let first_ok = first_ok.unwrap();
    println!("rc2: partition 0 first acknowledged on node {spare} {first_ok:?} after the listing");
    assert!(
        first_ok <= Duration::from_secs(10),
        "partition 0's produce on the read copy's node took {first_ok:?}"
    );
}

const DB4: &str = "rcr_db";
const ACCOUNTS: i64 = 100;
const OPENING: i64 = 1000;
/// The one-way delay of Raft frames to the read copy's node in the lagging
/// part. Below `sprig_raft`'s 250 ms per read-barrier try: at 300 ms no try
/// is answered in time and every exact read there fails with 39110.
const LAG_MS: u64 = 150;

/// Transfers of 1 between two accounts in (mostly) different shards,
/// through gateway 1, until `stop`; how many committed.
fn bank_writer(stop: Arc<std::sync::atomic::AtomicBool>) -> tokio::task::JoinHandle<u64> {
    tokio::spawn(async move {
        let mut conn = Conn::new(opts(1, DB4)).await.unwrap();
        let mut done = 0u64;
        let mut round = 0i64;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            round += 1;
            let from = round * 7 % ACCOUNTS;
            let to = (round * 13 + 50) % ACCOUNTS;
            if from == to {
                continue;
            }
            let res = async {
                conn.query_drop("BEGIN").await?;
                conn.query_drop(format!("UPDATE bank SET bal = bal - 1 WHERE id = {from}"))
                    .await?;
                conn.query_drop(format!("UPDATE bank SET bal = bal + 1 WHERE id = {to}"))
                    .await?;
                conn.query_drop("COMMIT").await
            }
            .await;
            match res {
                Ok(()) => done += 1,
                Err(_) => {
                    let _ = conn.query_drop("ROLLBACK").await;
                }
            }
        }
        let _ = conn.disconnect().await;
        done
    })
}

/// 20 reads of the bank's total on gateway `n` (reader sessions,
/// alternately exact and bounded) while `bank_writer` runs; the reads that
/// didn't give every account and the whole total.
async fn bank_reads(n: u64, what: &str) -> (u64, Vec<String>) {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = bank_writer(Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut c = Conn::new(opts(n, &format!("{DB4}@replica"))).await.unwrap();
    let mut wrong = Vec::new();
    for i in 0..20 {
        let hint = if i % 2 == 0 {
            "/*+ READ_FROM(follower) */"
        } else {
            ""
        };
        let q = format!("SELECT {hint} CAST(SUM(bal) AS SIGNED), COUNT(*) FROM bank");
        let got: Result<Option<(i64, i64)>, _> = c.query_first(q).await;
        match got {
            Ok(Some((sum, n))) if sum == ACCOUNTS * OPENING && n == ACCOUNTS => {}
            other => wrong.push(format!(
                "{what} read {i}: {:?}",
                other.map_err(|e| code(&e))
            )),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = c.disconnect().await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    (w.await.unwrap(), wrong)
}

/// `rounds` updates of the split table through gateway 1, each followed at
/// once by an exact read of its sum on gateway `n`; answers that missed
/// the update. `sum` is the table's sum before and after.
async fn exact_after_updates(n: u64, rounds: i64, sum: &mut i64, what: &str) -> Vec<String> {
    let mut reader = Conn::new(opts(n, &format!("{DB4}@replica"))).await.unwrap();
    let mut writer = Conn::new(opts(1, DB4)).await.unwrap();
    let exact = "SELECT /*+ READ_FROM(follower) */ CAST(SUM(v) AS SIGNED) FROM p";
    let mut wrong = Vec::new();
    for r in 0..rounds {
        let id = r * 37 % SPLIT_ROWS;
        writer
            .query_drop(format!("UPDATE p SET v = v + 1 WHERE id = {id}"))
            .await
            .unwrap();
        *sum += 1;
        let got: Result<Option<i64>, _> = reader.query_first(exact).await;
        match got {
            Ok(Some(g)) if g == *sum => {}
            other => wrong.push(format!(
                "{what} exact read after update {r}: {:?}, want {sum}",
                other.map_err(|e| code(&e))
            )),
        }
    }
    let _ = reader.disconnect().await;
    let _ = writer.disconnect().await;
    wrong
}

/// SE2230: with `replication.global_snapshot` on (the default), a reader
/// session's statement on a read copy's node reads the split tables'
/// shard units on that node's copies, not on the shards' leaders, and
/// answers exactly what the leaders would at its snapshot:
/// - caught up: 30 bounded reads and 10 exact reads (each right after an
///   update through gateway 1, which it must see) ask the shards' leaders
///   fewer than once per read (old code: 1954 remote reads for these 40);
/// - a bank (100 accounts, transfers across shards through gateway 1):
///   20 of 20 reads on the copy's node give the whole total while the
///   transfers run;
/// - with `SPRIGDB_TEST_LINK_DELAY_FILE` set for the stack: Raft frames to
///   the copy's node wait `LAG_MS` (a copy that lags), and the bank and
///   exact reads hold again (the copy waits or the read goes to the
///   leader; never a stale answer).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4 with placement on, balancer off, and a tenant"]
async fn a_reader_session_reads_split_tables_on_its_read_copy() {
    if groups_own() {
        println!("rc3: skipped: partition groups are placed on their own here");
        return;
    }
    let (global, dc) = stores().await;
    let name = var("SPRIG_LIVE_TENANT");
    let tenant = tenant_id(global.as_ref(), &name).await;
    no_read_copies(dc.as_ref(), tenant, &name).await;
    let delay_file = std::env::var("SPRIGDB_TEST_LINK_DELAY_FILE").ok();
    if let Some(f) = &delay_file {
        std::fs::write(f, "").unwrap();
    }
    sql(1, "", &format!("DROP DATABASE IF EXISTS {DB4}")).await;
    sql(1, "", &format!("CREATE DATABASE {DB4}")).await;
    sql(
        1,
        DB4,
        "CREATE TABLE p (id INT PRIMARY KEY, v INT) SHARDS = 4",
    )
    .await;
    for chunk in 0..4 {
        let values: Vec<String> = (chunk * 100..(chunk + 1) * 100)
            .map(|i| format!("({i}, {i})"))
            .collect();
        sql(
            1,
            DB4,
            &format!("INSERT INTO p VALUES {}", values.join(",")),
        )
        .await;
    }
    sql(
        1,
        DB4,
        "CREATE TABLE bank (id INT PRIMARY KEY, bal INT) SHARDS = 4",
    )
    .await;
    let values: Vec<String> = (0..ACCOUNTS).map(|i| format!("({i}, {OPENING})")).collect();
    sql(
        1,
        DB4,
        &format!("INSERT INTO bank VALUES {}", values.join(",")),
    )
    .await;
    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let spare = (1..=4u64)
        .find(|n| !d.voters.contains(n))
        .expect("a node outside the tenant's voters");
    let voter = d.voters[0];
    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "1",
        "--reason",
        "test: SE2230",
    ]);

    // The spare node holds every unit of the tenant its voter holds, and a
    // reader session there gives the whole sum.
    let sum_q = "SELECT CAST(SUM(v) AS SIGNED) FROM p";
    let t0 = Instant::now();
    loop {
        let want = units_on(voter, tenant).await.unwrap_or_default();
        let have = units_on(spare, tenant).await.unwrap_or_default();
        let full = if !want.is_empty() && want.is_subset(&have) {
            match Conn::new(opts(spare, &format!("{DB4}@replica"))).await {
                Ok(mut c) => {
                    let r: Result<Option<i64>, _> = c.query_first(sum_q).await;
                    let _ = c.disconnect().await;
                    matches!(r, Ok(Some(SPLIT_SUM)))
                }
                Err(_) => false,
            }
        } else {
            false
        };
        if full {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "node {spare} never served the whole table: holds {have:?} of {want:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    println!(
        "rc3: node {spare} holds the tenant's units and serves the sum after {:?}",
        t0.elapsed()
    );

    // Caught up.
    let remote = "sprig_snapshot_remote_reads_total";
    let (r0, f0) = (metric(spare, remote).await, served_on(spare).await);
    let mut reader = Conn::new(opts(spare, &format!("{DB4}@replica")))
        .await
        .unwrap();
    let mut wrong: Vec<String> = Vec::new();
    for i in 0..30 {
        let got: Option<i64> = reader.query_first(sum_q).await.unwrap();
        if got != Some(SPLIT_SUM) {
            wrong.push(format!("bounded read {i}: {got:?}"));
        }
    }
    let _ = reader.disconnect().await;
    let mut sum = SPLIT_SUM;
    wrong.extend(exact_after_updates(spare, 10, &mut sum, "caught up").await);
    let (r1, f1) = (metric(spare, remote).await, served_on(spare).await);
    println!(
        "rc3: caught up: node {spare}: 40 reads, remote reads {r0} -> {r1}, follower reads {f0} -> {f1}, wrong {wrong:?}"
    );
    let caught_up_remote = r1 - r0;

    // A bank while transfers run.
    let (moves, bad) = bank_reads(spare, "bank").await;
    let r2 = metric(spare, remote).await;
    println!(
        "rc3: bank: {moves} transfers during 20 reads on node {spare}; remote reads {r1} -> {r2}; wrong {bad:?}"
    );
    wrong.extend(bad);

    // A copy that lags: Raft frames to the spare node wait LAG_MS. Its
    // barriers take more than COPY_LAG_BOUND, so reader sessions read the
    // shards on their leaders (SE2230 (b)), about as fast as before copies
    // were read (old routing: 11.2 s for the 10 exact reads; waiting on the
    // lagging copy, shard after shard: 78-107 s).
    let mut lag_exact: Option<(Duration, f64)> = None;
    if let Some(f) = &delay_file {
        std::fs::write(f, format!("{spare} {LAG_MS}\n")).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (moves, bad) = bank_reads(spare, "lagging bank").await;
        let r3 = metric(spare, remote).await;
        println!(
            "rc3: lagging ({LAG_MS} ms to node {spare}): bank: {moves} transfers during 20 reads; remote reads {r2} -> {r3}; wrong {bad:?}"
        );
        wrong.extend(bad);
        let t = Instant::now();
        let bad = exact_after_updates(spare, 10, &mut sum, "lagging").await;
        let r4 = metric(spare, remote).await;
        let took = t.elapsed();
        println!(
            "rc3: lagging: 10 exact reads after updates in {took:?}; remote reads {r3} -> {r4}; wrong {bad:?}"
        );
        lag_exact = Some((took, r4 - r3));
        wrong.extend(bad);
        std::fs::write(f, "").unwrap();
    } else {
        println!("rc3: no SPRIGDB_TEST_LINK_DELAY_FILE: the lagging copy part is skipped");
    }
    sprigctl(&[
        "unit",
        "read-copies",
        &name,
        "0",
        "--reason",
        "test: SE2230 done",
    ]);
    assert!(
        wrong.is_empty(),
        "wrong answers on the read copy: {wrong:?}"
    );
    assert!(
        caught_up_remote < 40.0,
        "node {spare}'s reader sessions asked shard leaders {caught_up_remote} times in 40 reads"
    );
    if let Some((took, remote)) = lag_exact {
        assert!(
            remote > 0.0,
            "the lagging copy's reads never went to the leaders"
        );
        assert!(
            took < Duration::from_secs(30),
            "10 exact reads on the lagging copy's node took {took:?}"
        );
    }
}

/// Whether gateway `n` leads `unit` (its Admin API's unit list); `None`
/// when it doesn't answer or holds no replica.
async fn leads(gw: u64, unit: u64) -> Option<bool> {
    let addr = format!("127.0.0.1:{}", base() + 100 * gw + 1);
    let mut conn = tokio::net::TcpStream::connect(&addr).await.ok()?;
    let req = format!("GET /admin/v1/engine/units HTTP/1.0\r\nHost: {addr}\r\n\r\n");
    conn.write_all(req.as_bytes()).await.ok()?;
    let mut out = Vec::new();
    let _ = conn.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    let (_, body) = text.split_once("\r\n\r\n")?;
    let lo = body.find('{')?;
    let hi = body.rfind('}')?;
    let v: serde_json::Value = serde_json::from_str(&body[lo..=hi]).ok()?;
    v["units"]
        .as_array()?
        .iter()
        .find(|u| u["unit"].as_u64() == Some(unit))
        .map(|u| u["leading"].as_bool() == Some(true))
}

/// The gateway (1..=3) leading `unit`, if one says so.
async fn leader_of(unit: u64) -> Option<u64> {
    for n in 1..=3u64 {
        if leads(n, unit).await == Some(true) {
            return Some(n);
        }
    }
    None
}

/// The first row's first column of `q` on `c`, as text (`None`: no row).
async fn first_text(c: &mut Conn, q: &str) -> Result<Option<String>, String> {
    let r: Option<mysql_async::Row> = c.query_first(q).await.map_err(|e| code(&e))?;
    Ok(r.and_then(|r| {
        r.get_opt::<mysql_async::Value, _>(0)
            .and_then(Result::ok)
            .map(|v| match v {
                mysql_async::Value::Bytes(b) => String::from_utf8_lossy(&b).into_owned(),
                other => other.as_sql(true),
            })
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 3 with placement on, spread shard leaders and remote participants (SE2645, see the module doc), and a tenant"]
async fn a_reader_session_sees_new_rows_of_a_shard_led_on_its_node() {
    const DBL: &str = "rcl_db";
    const ROWS_L: i64 = 400;
    let (global, _) = stores().await;
    let tenant = tenant_id(global.as_ref(), &var("SPRIG_LIVE_TENANT")).await;
    sql(1, "", &format!("DROP DATABASE IF EXISTS {DBL}")).await;
    sql(1, "", &format!("CREATE DATABASE {DBL}")).await;
    sql(
        1,
        DBL,
        "CREATE TABLE s (id INT NOT NULL PRIMARY KEY, v INT NOT NULL) SHARDS = 4",
    )
    .await;
    let vals: Vec<String> = (1..=ROWS_L).map(|i| format!("({i},{i})")).collect();
    sql(1, DBL, &format!("INSERT INTO s VALUES {}", vals.join(","))).await;
    // A gateway leading a shard unit of the table but not the tenant's
    // unit, the same for 2 s.
    let shards: Vec<(u32, u64)> = (2..=5u32)
        .filter_map(|s| sprig_engine::shards::shard_unit(tenant, s).map(|u| (s, u.0)))
        .collect();
    let t0 = Instant::now();
    let (n, mine) = loop {
        let home = leader_of(tenant).await;
        let mut found = None;
        for (s, u) in &shards {
            if let Some(l) = leader_of(*u).await
                && Some(l) != home
            {
                found = Some((l, *s));
                break;
            }
        }
        if let Some((l, s)) = found {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let u = sprig_engine::shards::shard_unit(tenant, s).unwrap().0;
            if leader_of(u).await == Some(l) && leader_of(tenant).await == home {
                let led: BTreeSet<u32> = {
                    let mut m = BTreeSet::new();
                    for (s2, u2) in &shards {
                        if leads(l, *u2).await == Some(true) {
                            m.insert(*s2);
                        }
                    }
                    m
                };
                println!("rcl: gw{l} leads shards {led:?}, the tenant's unit is led on gw{home:?}");
                break (l, led);
            }
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "no gateway leads a shard unit without leading the tenant's (spread shard leaders?)"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    // Rows of those shards, by the plan's partition of a point read.
    let mut c1 = Conn::new(opts(1, DBL)).await.unwrap();
    let mut ids = Vec::new();
    for id in 1..=ROWS_L {
        let row: Option<mysql_async::Row> = c1
            .query_first(format!("EXPLAIN SELECT v FROM s WHERE id = {id}"))
            .await
            .unwrap();
        let partitions: Option<String> =
            row.and_then(|r| r.get_opt("partitions").and_then(Result::ok));
        if let Some(p) = partitions
            && let Some(s) = p.strip_prefix("shard").and_then(|x| x.parse::<u32>().ok())
            && mine.contains(&s)
        {
            ids.push(id);
            if ids.len() == 5 {
                break;
            }
        }
    }
    assert_eq!(ids.len(), 5, "rows of gw{n}'s shards {mine:?}");
    let mut rc = Conn::new(opts(n, &format!("{DBL}@replica"))).await.unwrap();
    let bound = Duration::from_secs(6);
    let (mut stale_exact, mut late_bounded) = (Vec::new(), Vec::new());
    for (i, id) in ids.iter().enumerate() {
        // No statement of this test writes the tenant's unit meanwhile.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let want = (id + 1000 * (i as i64 + 1)).to_string();
        sql(1, DBL, &format!("UPDATE s SET v = {want} WHERE id = {id}")).await;
        let exact = first_text(
            &mut rc,
            &format!("/*+ READ_FROM(follower) */ SELECT v FROM s WHERE id = {id}"),
        )
        .await;
        if exact != Ok(Some(want.clone())) {
            stale_exact.push(format!("row {id}: {exact:?}, want {want}"));
        }
        let t0 = Instant::now();
        loop {
            let got = first_text(&mut rc, &format!("SELECT v FROM s WHERE id = {id}")).await;
            if got == Ok(Some(want.clone())) {
                break;
            }
            if t0.elapsed() > bound {
                late_bounded.push(format!(
                    "row {id}: {got:?} after {:?}, want {want}",
                    t0.elapsed()
                ));
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        println!(
            "rcl: row {id}: exact {exact:?}; bounded saw it after {:?}",
            t0.elapsed()
        );
    }
    println!("rcl: 30 s with no writes");
    tokio::time::sleep(Duration::from_secs(30)).await;
    let mut rc = Conn::new(opts(n, &format!("{DBL}@replica"))).await.unwrap();
    let reader_sum = first_text(&mut rc, "SELECT SUM(v) FROM s").await;
    let plain_sum = first_text(&mut c1, "SELECT SUM(v) FROM s").await;
    println!(
        "rcl: gw{n} (shards {mine:?}): exact stale {stale_exact:?}; bounded late {late_bounded:?}; \
         after 30 s idle: reader sum {reader_sum:?}, gw1 sum {plain_sum:?}"
    );
    assert!(
        stale_exact.is_empty(),
        "exact reads that missed the write before them: {stale_exact:?}"
    );
    assert!(
        late_bounded.is_empty(),
        "bounded reads beyond their bound: {late_bounded:?}"
    );
    assert!(
        plain_sum.as_ref().is_ok_and(Option::is_some),
        "gw1's sum: {plain_sum:?}"
    );
    assert_eq!(
        reader_sum, plain_sum,
        "a reader's sum on gw{n} after 30 s idle"
    );
}
