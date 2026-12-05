//! The clock stop (N2 M12 step 8, N2P-4, SE1610) on three replicated
//! gateways: gateway 3 restarted with its clock 300 ms ahead
//! (`SPRIGDB_TEST_CLOCK_OFFSET_MS`, test clusters only) against
//! `replication.max_offset_ms` 250 (80%: 200 ms; half: 125 ms).
//!
//! - `replication.global_snapshot` off: it leads nothing (as before M12)
//!   and still serves its reader sessions.
//! - On: it refuses statements with 38702 (`ER_SPRIG_CLOCK_OFFSET`), an
//!   open session (inside a transaction too) is refused and then closed at
//!   its next command, `sprig_node_clock_not_serving` is 1, the process
//!   keeps running and leads nothing; the other gateways serve.
//! - Hysteresis: moved to +150 ms (60%) it stays stopped; to +50 ms it
//!   serves again.
//! - Back at +300 ms, turning the setting off makes it serve again.
//! - Restarted without the offset, it serves.
//! - The other protocols (SE1820), with gateway 3 made the tenant's home so
//!   an AMQP connection is served there, then stopped by the watch's skew
//!   file: that AMQP connection is closed (`CONNECTION_FORCED`), Kafka
//!   `ListOffsets` gets `NOT_LEADER_OR_FOLLOWER` (counted under
//!   `sprig_node_clock_refused_total{what="kafka"}`), a new reader login is
//!   sent to another copy and reads, an open reader session gets 38702.
//!
//! The offset is moved while running through the watch's skew file
//! (`SPRIGDB_ENGINE_CLOCK_SKEW_FILE`, added to what the clock watch reads);
//! the engine's own clock keeps the +300 ms of the restart.
//!
//! Sessions on gateway 3 are reader sessions (`<db>@replica`): a reader
//! login stays on a node holding a copy, so its statements run there (while
//! it serves; a stopped node sends new reader logins on, SE1820); other
//! logins are handed to the tenant's leader at login (M7), which a stopped
//! node never is.
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_STATE SPRIG_LIVE_BIN
//! cargo test -p sprig-gateway --test clock_stop_live -- --ignored --nocapture
//! ```
//!
//! It works in a database of its own (`nclk_db`), dropped at the start, and
//! leaves gateway 3 restarted without an offset and the setting unset.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::float_cmp,
    missing_docs
)]

use std::future::Future;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: needs SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, \
     SPRIG_LIVE_GW1..3_MYSQL, SPRIG_LIVE_PORT, SPRIG_LIVE_STATE; tools/live/README.md";

const DB: &str = "nclk_db";
const ROWS: i64 = 50;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn base() -> u64 {
    std::env::var("SPRIG_LIVE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(45_000)
}

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn skew_file() -> PathBuf {
    PathBuf::from(var("SPRIG_LIVE_STATE")).join("clock-skew-gw3")
}

/// `tools/live/stack.sh <args>` with `env` added.
fn stack(args: &[&str], env: &[(&str, &str)]) {
    let out = std::process::Command::new("bash")
        .arg(root().join("tools/live/stack.sh"))
        .args(args)
        .envs(env.iter().copied())
        .output()
        .expect("stack.sh runs");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "stack.sh {args:?}: {text}");
    println!("stack.sh {args:?}: {}", text.trim());
}

fn opts(n: u64, db: &str) -> OptsBuilder {
    let addr = var(&format!("SPRIG_LIVE_GW{n}_MYSQL"));
    let (host, port) = addr.rsplit_once(':').unwrap();
    OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(Some(db))
        .prefer_socket(false)
        // No settings queries at connect: the first statement is ours.
        .max_allowed_packet(Some(16 << 20))
        .wait_timeout(Some(28_800))
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
}

fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(s) => Some(s.code),
        _ => None,
    }
}

/// A reader session on gateway `n`.
async fn reader(n: u64) -> Result<Conn, Option<u16>> {
    Conn::new(opts(n, &format!("{DB}@replica")))
        .await
        .map_err(|e| code(&e))
}

async fn count(c: &mut Conn) -> Result<i64, Option<u16>> {
    c.query_first::<i64, _>("SELECT COUNT(*) FROM t")
        .await
        .map(Option::unwrap_or_default)
        .map_err(|e| code(&e))
}

/// A fresh reader session's count on gateway `n`.
async fn read_on(n: u64) -> Result<i64, Option<u16>> {
    let mut c = reader(n).await?;
    let r = count(&mut c).await;
    let _ = c.disconnect().await;
    r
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

/// `metric`'s value on gateway `n` (summed over its label sets); `None`
/// when the gateway doesn't answer or doesn't record it.
async fn metric(n: u64, metric: &str) -> Option<f64> {
    let text = http_text(&format!("127.0.0.1:{}", base() + 90 + n), "/metrics").await;
    let mut seen = None;
    for l in text.lines() {
        let Some((name, v)) = l.rsplit_once(' ') else {
            continue;
        };
        if name == metric || name.starts_with(&format!("{metric}{{")) {
            *seen.get_or_insert(0.0) += v.parse::<f64>().unwrap_or(0.0);
        }
    }
    seen
}

async fn wait_for<F, Fut>(what: &str, within: Duration, mut cond: F) -> Duration
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let t0 = Instant::now();
    loop {
        if cond().await {
            let took = t0.elapsed();
            println!("{what}: after {:.1} s", took.as_secs_f64());
            return took;
        }
        assert!(t0.elapsed() < within, "{what}: not within {within:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn gauge(n: u64) -> f64 {
    metric(n, "sprig_node_clock_not_serving")
        .await
        .unwrap_or(0.0)
}

async fn offset(n: u64) -> f64 {
    metric(n, "sprig_node_clock_offset_seconds")
        .await
        .unwrap_or(0.0)
}

async fn leaders(n: u64) -> f64 {
    metric(n, "sprig_node_leaders").await.unwrap_or(-1.0)
}

/// The tenant's id, from the stack's `tenants` file.
fn tenant_id() -> u64 {
    let t =
        std::fs::read_to_string(PathBuf::from(var("SPRIG_LIVE_STATE")).join("tenants")).unwrap();
    let name = var("SPRIG_LIVE_TENANT");
    t.lines()
        .filter_map(|l| l.split_once(' '))
        .filter(|(n, _)| *n == name)
        .filter_map(|(_, id)| id.trim().parse().ok())
        .next_back()
        .unwrap_or_else(|| panic!("no tenant {name} in the stack's tenants file"))
}

/// A `UnitPeer.Get` of the tenant's own unit on gateway `n`'s peer listener
/// (plaintext on loopback without `[tls]`): `Ok` or the status code with the
/// MySQL error number it carries.
async fn unit_peer_get(n: u64, tenant: u64) -> Result<(), (tonic::Code, u16)> {
    use sprig_api::proto::internal::unit_peer_client::UnitPeerClient;
    use sprig_api::proto::internal::{UnitGetRequest, UnitReadAt, UnitTxnRef};
    let addr = format!("http://127.0.0.1:{}", base() + 100 * n + 3);
    let ch = tonic::transport::Endpoint::from_shared(addr)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let req = UnitGetRequest {
        at: Some(UnitReadAt {
            txn: Some(UnitTxnRef {
                unit: tenant,
                tenant,
                coord_node: 1,
                coord_txn: 1,
                coord_epoch: 0,
                start_ts: 0,
                isolation: 0,
            }),
            rts: 1,
            uncertainty_limit: 1,
        }),
        keys: Vec::new(),
    };
    match UnitPeerClient::new(ch).get(req).await {
        Ok(_) => Ok(()),
        Err(s) => Err((
            s.code(),
            sprig_api::status::from_status(&s).protocol().mysql_errno,
        )),
    }
}

/// The skew file's raw milliseconds (once gateway 3 runs without the test
/// offset, they are its whole offset).
fn write_skew(ms: i64) {
    std::fs::write(skew_file(), ms.to_string()).unwrap();
    println!("skew file: {ms} ms");
}

/// `metric`'s samples on gateway `n` whose labels contain `label`, summed.
async fn metric_labelled(n: u64, metric: &str, label: &str) -> f64 {
    let text = http_text(&format!("127.0.0.1:{}", base() + 90 + n), "/metrics").await;
    text.lines()
        .filter(|l| l.starts_with(&format!("{metric}{{")) && l.contains(label))
        .filter_map(|l| l.rsplit_once(' ').and_then(|(_, v)| v.parse::<f64>().ok()))
        .sum()
}

/// Whether gateway `n` leads the tenant's own unit, by its own report.
async fn leads_tenant(n: u64, tenant: u64) -> bool {
    let v: serde_json::Value = serde_json::from_str(
        &http_text(
            &var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            "/admin/v1/engine/units",
        )
        .await,
    )
    .unwrap_or(serde_json::Value::Null);
    v["units"].as_array().is_some_and(|a| {
        a.iter()
            .any(|u| u["unit"].as_u64() == Some(tenant) && u["leading"].as_bool() == Some(true))
    })
}

/// An AMQP 0-9-1 connection to gateway `n`, vhost `DB`, with a queue
/// declared on it (so it is open and served).
async fn amqp_open(n: u64) -> lapin::Connection {
    use lapin::options::QueueDeclareOptions;
    use lapin::types::FieldTable;
    let url = format!(
        "amqp://{}:{}@{}/{DB}",
        var("SPRIG_LIVE_USER"),
        var("SPRIG_LIVE_PASSWORD"),
        var(&format!("SPRIG_LIVE_GW{n}_AMQP"))
    );
    let conn = lapin::Connection::connect(&url, lapin::ConnectionProperties::default())
        .await
        .expect("AMQP login");
    let ch = conn.create_channel().await.unwrap();
    ch.queue_declare(
        "nclk_q".into(),
        QueueDeclareOptions::default(),
        FieldTable::default(),
    )
    .await
    .unwrap();
    conn
}

/// Kafka `ListOffsets` (v1) of `DB`.ev partition 0 on gateway `n`: the
/// partition's error code.
async fn kafka_list_offsets(n: u64) -> i16 {
    use sprig_proto_kafka::client::Client;
    use sprig_proto_kafka::messages::list_offsets_request::{
        ListOffsetsPartition, ListOffsetsTopic,
    };
    use sprig_proto_kafka::messages::{ListOffsetsRequest, ListOffsetsResponse};
    let tcp = tokio::net::TcpStream::connect(var(&format!("SPRIG_LIVE_GW{n}_KAFKA")))
        .await
        .unwrap();
    let mut c = Client::new(tcp, "clock-stop-live");
    c.sasl_plain(&var("SPRIG_LIVE_USER"), &var("SPRIG_LIVE_PASSWORD"))
        .await
        .unwrap();
    let r: ListOffsetsResponse = c
        .call(
            1,
            &ListOffsetsRequest {
                replica_id: -1,
                topics: vec![ListOffsetsTopic {
                    name: format!("{DB}.ev"),
                    partitions: vec![ListOffsetsPartition {
                        partition_index: 0,
                        timestamp: -1,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    r.topics[0].partitions[0].error_code
}

fn set_skew(ms: i64) {
    std::fs::write(skew_file(), ms.to_string()).unwrap();
    println!("skew file: {ms} ms (gateway 3 at {} ms)", 300 + ms);
}

#[tokio::test]
#[ignore = "live: needs a 3-gateway engine stack (tools/live/stack.sh up 3)"]
async fn a_node_beyond_the_clock_bound_stops_serving_and_comes_back() {
    // Setup through gateway 1 (handed to the tenant's leader at login).
    // replication.max_offset_ms keeps its default, 250. The setting is on
    // by default (SE1614): the first phase turns it off.
    stack(&["setdc", "replication.global_snapshot", "false"], &[]);
    let mut c1 = Conn::new(opts(1, DB).db_name(None::<String>))
        .await
        .unwrap();
    let _ = c1
        .query_drop(format!("DROP STREAM {DB}.ev IMMEDIATE"))
        .await;
    c1.query_drop(format!("DROP DATABASE IF EXISTS {DB}"))
        .await
        .unwrap();
    c1.query_drop(format!("CREATE DATABASE {DB}"))
        .await
        .unwrap();
    c1.query_drop(format!("USE {DB}")).await.unwrap();
    c1.query_drop("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)")
        .await
        .unwrap();
    let values: Vec<String> = (1..=ROWS).map(|i| format!("({i}, {i})")).collect();
    c1.query_drop(format!("INSERT INTO t VALUES {}", values.join(",")))
        .await
        .unwrap();
    // A stream for the Kafka check at the end (SE1820).
    c1.query_drop(format!("CREATE STREAM {DB}.ev PARTITIONS 1"))
        .await
        .unwrap();
    c1.query_drop(format!(
        "INSERT INTO {DB}.ev (key, value) VALUES ('k', 'v')"
    ))
    .await
    .unwrap();
    drop(c1);
    wait_for(
        "gateway 3 reads the rows",
        Duration::from_secs(30),
        || async { read_on(3).await == Ok(ROWS) },
    )
    .await;
    assert_eq!(gauge(3).await, 0.0);

    // Gateway 3 restarted 300 ms ahead; the setting off.
    set_skew(0);
    let skew = skew_file().display().to_string();
    stack(&["stop", "gw3"], &[]);
    stack(
        &["start", "gw3"],
        &[
            ("SPRIGDB_TEST_CLOCK_OFFSET_MS", "300"),
            ("SPRIGDB_ENGINE_CLOCK_SKEW_FILE", skew.as_str()),
        ],
    );
    let to_bad = wait_for(
        "off: gateway 3 out of bounds, leading nothing",
        Duration::from_secs(90),
        || async { offset(3).await > 0.24 && leaders(3).await == 0.0 },
    )
    .await;
    println!(
        "offsets: gw1 {:.3} gw2 {:.3} gw3 {:.3} s",
        offset(1).await,
        offset(2).await,
        offset(3).await
    );
    wait_for(
        "off: gateway 3 still serves",
        Duration::from_secs(30),
        || async { read_on(3).await == Ok(ROWS) },
    )
    .await;
    assert_eq!(gauge(3).await, 0.0, "the setting is off: it serves");
    let tenant = tenant_id();
    let before = unit_peer_get(3, tenant).await;
    println!("UnitPeer.Get on gateway 3, serving: {before:?}");
    assert!(
        !matches!(before, Err((_, 38702))),
        "a serving node doesn't answer 38702"
    );
    // Sessions open before the stop: one idle, one inside a transaction.
    let mut idle = reader(3).await.unwrap();
    assert_eq!(count(&mut idle).await, Ok(ROWS));
    let mut in_txn = reader(3).await.unwrap();
    in_txn.query_drop("BEGIN").await.unwrap();
    assert_eq!(count(&mut in_txn).await, Ok(ROWS));

    // The setting on: gateway 3 stops serving.
    stack(&["setdc", "replication.global_snapshot", "true"], &[]);
    let to_stop = wait_for(
        "on: gateway 3 stops serving",
        Duration::from_secs(30),
        || async { gauge(3).await == 1.0 },
    )
    .await;
    // A new reader login is sent to another copy at login (SE1820) and
    // reads there.
    assert_eq!(read_on(3).await, Ok(ROWS), "a new reader login, sent on");
    // The open sessions: the next statement refused (inside the
    // transaction too), then closed.
    assert_eq!(count(&mut in_txn).await, Err(Some(38702)));
    let after = count(&mut in_txn).await;
    assert!(
        matches!(after, Err(Some(38702) | None)),
        "closed after the refusal: {after:?}"
    );
    assert_eq!(count(&mut idle).await, Err(Some(38702)));
    assert!(matches!(count(&mut idle).await, Err(Some(38702) | None)));
    drop((idle, in_txn));
    // A ROLLBACK passes admission; a session already marked to close
    // answers its next command, whatever it is, with 38702 and closes.
    let mut rb = reader(3).await.unwrap();
    let r = rb.query_drop("ROLLBACK").await.map_err(|e| code(&e));
    assert!(matches!(r, Ok(()) | Err(Some(38702))), "ROLLBACK: {r:?}");
    drop(rb);
    // The open ones were refused at their safe point, as sessions marked to
    // close.
    let refused = metric(3, "sprig_node_clock_refused_total")
        .await
        .unwrap_or(0.0);
    let marked = metric(3, "sprig_node_sessions_closed_clock_total")
        .await
        .unwrap_or(0.0);
    assert!(marked >= 2.0, "sessions marked to close: {marked}");
    // UnitPeer reads it would serve for other nodes: retryable UNAVAILABLE
    // carrying 38702, so a reader looks for the unit's new leader.
    let peer = unit_peer_get(3, tenant).await;
    println!("UnitPeer.Get on gateway 3, stopped: {peer:?}");
    assert_eq!(peer, Err((tonic::Code::Unavailable, 38702)));
    // The process keeps running and leads nothing; the others serve.
    assert_eq!(leaders(3).await, 0.0);
    assert_eq!(gauge(1).await, 0.0);
    assert_eq!(gauge(2).await, 0.0);
    for n in [1, 2] {
        assert_eq!(read_on(n).await, Ok(ROWS), "gateway {n} serves");
    }
    // A login to gateway 3 that isn't a reader is handed to the leader.
    let mut w = Conn::new(opts(3, DB)).await.unwrap();
    w.query_drop("UPDATE t SET v = v + 1 WHERE id = 1")
        .await
        .unwrap();
    drop(w);

    // Hysteresis: at +150 ms (60%) it stays stopped.
    set_skew(-150);
    wait_for(
        "+150 ms: gateway 3's offset in the band",
        Duration::from_secs(60),
        || async {
            let o = offset(3).await;
            o > 0.125 && o < 0.2
        },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(gauge(3).await, 1.0, "still stopped between 50% and 80%");
    assert_eq!(read_on(3).await, Ok(ROWS), "reader logins still sent on");

    // Under half the bound: it serves again.
    set_skew(-250);
    let to_serve = wait_for(
        "+50 ms: gateway 3 serves again",
        Duration::from_secs(60),
        || async { gauge(3).await == 0.0 },
    )
    .await;
    wait_for(
        "+50 ms: gateway 3 reads",
        Duration::from_secs(20),
        || async { read_on(3).await == Ok(ROWS) },
    )
    .await;
    println!(
        "gateway 3 leads {} units after it serves again",
        leaders(3).await
    );

    // Back out of bounds, then the setting off: it serves (leading nothing).
    set_skew(0);
    wait_for(
        "+300 ms: gateway 3 stops again",
        Duration::from_secs(60),
        || async { gauge(3).await == 1.0 },
    )
    .await;
    stack(&["setdc", "replication.global_snapshot", "false"], &[]);
    wait_for(
        "setting off: gateway 3 serves",
        Duration::from_secs(30),
        || async { gauge(3).await == 0.0 },
    )
    .await;
    assert_eq!(read_on(3).await, Ok(ROWS));
    assert_eq!(
        leaders(3).await,
        0.0,
        "still out of bounds: it leads nothing"
    );

    // Restarted without the test offset, the watch's skew file at 0: it
    // serves.
    write_skew(0);
    stack(&["stop", "gw3"], &[]);
    stack(
        &["start", "gw3"],
        &[("SPRIGDB_ENGINE_CLOCK_SKEW_FILE", skew.as_str())],
    );
    stack(&["setdc", "replication.global_snapshot", "-"], &[]);
    wait_for(
        "restarted: gateway 3 reads",
        Duration::from_secs(60),
        || async { read_on(3).await == Ok(ROWS) },
    )
    .await;
    assert_eq!(gauge(3).await, 0.0);

    // The other protocols (SE1820), with gateway 3 leading the tenant so
    // its AMQP connections are served there.
    stack(
        &["ctl", "unit", "home", &var("SPRIG_LIVE_TENANT"), "3"],
        &[],
    );
    wait_for(
        "gateway 3 leads the tenant",
        Duration::from_secs(90),
        || async { leads_tenant(3, tenant).await },
    )
    .await;
    let amqp = amqp_open(3).await;
    let kafka_before = kafka_list_offsets(3).await;
    println!("Kafka ListOffsets on gateway 3, serving: error {kafka_before}");
    let mut open_reader = reader(3).await.unwrap();
    assert_eq!(count(&mut open_reader).await, Ok(ROWS));
    let kafka_refused0 = metric_labelled(3, "sprig_node_clock_refused_total", "kafka").await;
    stack(&["setdc", "replication.global_snapshot", "true"], &[]);
    write_skew(300);
    wait_for(
        "+300 ms again: gateway 3 stops",
        Duration::from_secs(60),
        || async { gauge(3).await == 1.0 },
    )
    .await;
    // AMQP: the connection served here is closed (CONNECTION_FORCED).
    wait_for(
        "AMQP connection on gateway 3 closed",
        Duration::from_secs(10),
        || async { !amqp.status().connected() },
    )
    .await;
    // Kafka: NOT_LEADER_OR_FOLLOWER, counted as a clock refusal.
    let kafka_after = kafka_list_offsets(3).await;
    println!("Kafka ListOffsets on gateway 3, stopped: error {kafka_after}");
    assert_eq!(kafka_after, 6, "NOT_LEADER_OR_FOLLOWER");
    let kafka_refused = metric_labelled(3, "sprig_node_clock_refused_total", "kafka").await;
    assert!(
        kafka_refused > kafka_refused0,
        "{kafka_refused0} -> {kafka_refused}"
    );
    // Readers: a new login is sent on and reads; the open one is refused.
    assert_eq!(read_on(3).await, Ok(ROWS), "a reader login, sent on");
    assert_eq!(count(&mut open_reader).await, Err(Some(38702)));
    drop(open_reader);
    stack(&["setdc", "replication.global_snapshot", "-"], &[]);
    write_skew(0);
    wait_for(
        "skew removed: gateway 3 serves",
        Duration::from_secs(60),
        || async { gauge(3).await == 0.0 },
    )
    .await;
    println!(
        "RESULT to_bad {:.1}s to_stop {:.1}s to_serve {:.1}s refused {refused} marked {marked} kafka_refused {kafka_refused}",
        to_bad.as_secs_f64(),
        to_stop.as_secs_f64(),
        to_serve.as_secs_f64()
    );
}
