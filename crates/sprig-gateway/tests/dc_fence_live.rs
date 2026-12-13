//! The DC fence at the unit, for every protocol (N3 M18 step 5, seam D4,
//! SE2104), on a stack of three data centres with self-fencing on:
//!
//! ```sh
//! SPRIG_LIVE_SELF_FENCE=1 tools/live/stack.sh up --dcs a:3,b:3,w:1 --wan a-b=30,a-w=60,b-w=80
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_PORT SPRIG_LIVE_STATE SPRIG_LIVE_BIN
//! cargo test -p sprig-gateway --test dc_fence_live -- --ignored --nocapture
//! ```
//!
//! (`tools/live/run.sh dc-fence` does all of it.)
//!
//! - Writes on every protocol succeed on dc-a's gateways while dc-a's
//!   controller grants permits; each node's fence at the unit is enforced
//!   (`sprig_gateway_unit_fence_enforcing` 1 on gw1-3).
//! - dc-a's controller is stopped (SIGSTOP): no permit is renewed, so within
//!   the permit's life (`ttl/2`, 5 s at the defaults) plus a renewal, every
//!   write on dc-a answers 39501 in its protocol's form: SQL errno 39501;
//!   Redis an error reply carrying 39501; MongoDB `NotWritablePrimary`
//!   (10107); Kafka `NOT_LEADER_OR_FOLLOWER` (6); an open AMQP connection is
//!   closed. The bound checked: the DC lease plus the fence lead (13 s).
//! - The controller is resumed: it confirms the DC lease before it grants
//!   again (it takes a new one if the old one expired), and writes on every
//!   protocol succeed again within 15 s.
//!
//! It works in a database of its own (`dcf_db`), dropped at the start.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IGNORE: &str = "live: needs a DC stack (SPRIG_LIVE_SELF_FENCE=1 tools/live/stack.sh up --dcs \
     a:3,b:3,w:1) and its env (SPRIG_LIVE_TENANT, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD, \
     SPRIG_LIVE_GW1_*); tools/live/README.md";

const DB: &str = "dcf_db";
/// The DC lease (10 s) plus the fence lead (3 s), at the defaults.
const BOUND: Duration = Duration::from_secs(13);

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

fn stack(args: &[&str]) {
    let out = std::process::Command::new("bash")
        .arg(root().join("tools/live/stack.sh"))
        .args(args)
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

fn opts(n: u64, db: Option<&str>) -> OptsBuilder {
    let addr = var(&format!("SPRIG_LIVE_GW{n}_MYSQL"));
    let (host, port) = addr.rsplit_once(':').unwrap();
    OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .db_name(db)
        .prefer_socket(false)
        .ssl_opts(Some(
            SslOpts::default().with_danger_accept_invalid_certs(true),
        ))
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

/// `metric`'s value on gateway `n` (summed over its label sets).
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

/// One write per protocol on dc-a's gateway 1; `Ok` or the error as the
/// client saw it.
struct Writers {
    n: u64,
    seq: u64,
}

impl Writers {
    async fn sql(&mut self) -> Result<(), String> {
        self.seq += 1;
        let mut c = Conn::new(opts(self.n, Some(DB)))
            .await
            .map_err(|e| e.to_string())?;
        let r = c
            .query_drop(format!("INSERT INTO t VALUES ({}, 1)", self.seq))
            .await
            .map_err(|e| match &e {
                mysql_async::Error::Server(s) => format!("errno {}: {}", s.code, s.message),
                e => e.to_string(),
            });
        let _ = c.disconnect().await;
        r
    }

    async fn redis(&mut self) -> Result<(), String> {
        self.seq += 1;
        let url = format!(
            "redis://{}:{}@{}",
            var("SPRIG_LIVE_USER"),
            var("SPRIG_LIVE_PASSWORD"),
            var(&format!("SPRIG_LIVE_GW{}_REDIS", self.n))
        );
        let c = redis::Client::open(url.as_str()).map_err(|e| e.to_string())?;
        let mut con = c
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| e.to_string())?;
        let r: redis::RedisResult<redis::Value> = redis::cmd("SET")
            .arg(format!("dcf:{}", self.seq))
            .arg("v")
            .query_async(&mut con)
            .await;
        r.map(|_| ()).map_err(|e| e.to_string())
    }

    async fn mongo(&mut self) -> Result<(), String> {
        use mongodb::bson::{Document, doc};
        self.seq += 1;
        let addr = var(&format!("SPRIG_LIVE_GW{}_MONGO", self.n));
        let uri = format!(
            "mongodb://{}:{}@{addr}/?authSource=admin&directConnection=true&retryWrites=false\
             &serverSelectionTimeoutMS=5000",
            var("SPRIG_LIVE_USER"),
            var("SPRIG_LIVE_PASSWORD"),
        );
        let client = mongodb::Client::with_uri_str(&uri)
            .await
            .map_err(|e| e.to_string())?;
        let r = client
            .database(DB)
            .collection::<Document>("docs")
            .insert_one(doc! {"_id": i64::try_from(self.seq).unwrap(), "v": 1})
            .await
            .map(|_| ())
            .map_err(|e| format!("{e:?}"));
        client.shutdown().await;
        r
    }

    /// A produce to partition 0 of `DB.ev`, sent to its leader (from
    /// Metadata on gateway 1): the partition's error code and message.
    async fn kafka(&mut self) -> Result<(), String> {
        use sprig_proto_kafka::messages::*;
        use sprig_proto_kafka::records::{Record, RecordBatch};
        self.seq += 1;
        let topic = format!("{DB}.ev");
        let mut c = kafka_conn(&var(&format!("SPRIG_LIVE_GW{}_KAFKA", self.n))).await?;
        let m: MetadataResponse = c
            .call(
                12,
                &MetadataRequest {
                    topics: Some(vec![metadata_request::MetadataRequestTopic {
                        name: Some(topic.clone()),
                        ..Default::default()
                    }]),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        let leader = m
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter())
            .find(|p| p.partition_index == 0)
            .map(|p| p.leader_id)
            .ok_or("no partition 0 in Metadata")?;
        let addr = m
            .brokers
            .iter()
            .find(|b| b.node_id == leader)
            .map(|b| format!("{}:{}", b.host, b.port))
            .ok_or_else(|| format!("no broker {leader} in Metadata"))?;
        let mut p = kafka_conn(&addr).await?;
        let batch = RecordBatch {
            last_offset_delta: 0,
            records: vec![Record {
                offset_delta: 0,
                value: Some(format!("v{}", self.seq).into_bytes()),
                ..Record::default()
            }],
            ..RecordBatch::default()
        }
        .to_bytes()
        .map_err(|e| e.to_string())?;
        let r: ProduceResponse = p
            .call(
                9,
                &ProduceRequest {
                    acks: -1,
                    timeout_ms: 10_000,
                    topic_data: vec![produce_request::TopicProduceData {
                        name: topic,
                        partition_data: vec![produce_request::PartitionProduceData {
                            index: 0,
                            records: Some(batch),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        let part = &r.responses[0].partition_responses[0];
        if part.error_code == 0 {
            Ok(())
        } else {
            Err(format!(
                "kafka error {}: {}",
                part.error_code,
                part.error_message.clone().unwrap_or_default()
            ))
        }
    }
}

async fn kafka_conn(
    addr: &str,
) -> Result<sprig_proto_kafka::client::Client<tokio::net::TcpStream>, String> {
    let s = tokio::net::TcpStream::connect(addr)
        .await
        .map_err(|e| e.to_string())?;
    let mut c = sprig_proto_kafka::client::Client::new(s, "dc-fence-live");
    c.sasl_plain(&var("SPRIG_LIVE_USER"), &var("SPRIG_LIVE_PASSWORD"))
        .await
        .map_err(|e| e.to_string())?;
    Ok(c)
}

/// An AMQP 0-9-1 connection to gateway `n`, vhost `DB`, with a queue
/// declared and a confirmed publish on it.
async fn amqp_open(n: u64) -> Result<(lapin::Connection, lapin::Channel), String> {
    use lapin::options::{ConfirmSelectOptions, QueueDeclareOptions};
    use lapin::types::FieldTable;
    let url = format!(
        "amqp://{}:{}@{}/{DB}",
        var("SPRIG_LIVE_USER"),
        var("SPRIG_LIVE_PASSWORD"),
        var(&format!("SPRIG_LIVE_GW{n}_AMQP"))
    );
    let conn = lapin::Connection::connect(&url, lapin::ConnectionProperties::default())
        .await
        .map_err(|e| e.to_string())?;
    let ch = conn.create_channel().await.map_err(|e| e.to_string())?;
    ch.confirm_select(ConfirmSelectOptions::default())
        .await
        .map_err(|e| e.to_string())?;
    ch.queue_declare(
        "dcf_q".into(),
        QueueDeclareOptions::default(),
        FieldTable::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
    amqp_publish(&ch).await?;
    Ok((conn, ch))
}

async fn amqp_publish(ch: &lapin::Channel) -> Result<(), String> {
    use lapin::BasicProperties;
    use lapin::options::BasicPublishOptions;
    ch.basic_publish(
        "".into(),
        "dcf_q".into(),
        BasicPublishOptions::default(),
        b"m",
        BasicProperties::default(),
    )
    .await
    .map_err(|e| e.to_string())?
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// `r` when it is the refusal `wanted` looks for; any other answer is
/// printed (once per distinct text), so a timeout shows what came instead.
fn refusal(what: &str, r: Result<(), String>, wanted: impl Fn(&str) -> bool) -> Option<String> {
    static LAST: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());
    match r {
        Err(e) if wanted(&e) => Some(e),
        other => {
            let text = format!("{what}: {:.300}", format!("{other:?}"));
            let mut last = LAST.lock().unwrap();
            if *last != text {
                println!("  ... {text}");
                last.clone_from(&text);
            }
            None
        }
    }
}

/// Runs `f` every 250 ms until it gives `Some`, at most `within`; the
/// value and when it came.
async fn until<T, F, Fut>(what: &str, within: Duration, mut f: F) -> (T, Duration)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let t = Instant::now();
    loop {
        if let Some(v) = f().await {
            return (v, t.elapsed());
        }
        assert!(t.elapsed() < within, "{what}: not within {within:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs a DC stack with self-fencing on (tools/live/run.sh dc-fence)"]
async fn a_dc_cut_from_its_controller_refuses_writes_on_every_protocol_then_recovers() {
    // The database, table, collection's database, stream and Redis's
    // database.
    let mut c = Conn::new(opts(1, None)).await.unwrap();
    for q in [
        format!("DROP STREAM {DB}.ev IMMEDIATE"),
        format!("DROP DATABASE IF EXISTS {DB}"),
    ] {
        let _ = c.query_drop(q).await;
    }
    for q in [
        format!("CREATE DATABASE {DB}"),
        format!("CREATE TABLE {DB}.t (id BIGINT PRIMARY KEY, v BIGINT)"),
        format!("CREATE STREAM {DB}.ev PARTITIONS 1"),
        "CREATE DATABASE IF NOT EXISTS redis".to_owned(),
    ] {
        c.query_drop(&q)
            .await
            .unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    drop(c);
    for n in 1..=3 {
        let (on, _) = until(
            "the fence at the unit enforced",
            Duration::from_secs(30),
            || async move {
                metric(n, "sprig_gateway_unit_fence_enforcing")
                    .await
                    .filter(|v| (*v - 1.0).abs() < f64::EPSILON)
            },
        )
        .await;
        println!("gw{n}: sprig_gateway_unit_fence_enforcing {on}");
    }
    let mut w = Writers { n: 1, seq: 0 };
    // Every protocol writes while the permits are renewed.
    until("SQL ready", Duration::from_secs(30), || sql_ready(1)).await;
    w.sql().await.expect("SQL before the cut");
    w.redis().await.expect("Redis before the cut");
    w.mongo().await.expect("MongoDB before the cut");
    until("a Kafka produce", Duration::from_secs(30), || {
        let mut k = Writers { n: 1, seq: 1_000 };
        async move { k.kafka().await.ok() }
    })
    .await;
    let (amqp, ch) = amqp_open(1).await.expect("AMQP before the cut");
    let refused0 = metric(1, "sprig_gateway_fenced_proposals_total")
        .await
        .unwrap_or(0.0);

    // dc-a's controller stops: its permits run out.
    stack(&["pause", "controller"]);
    let cut = Instant::now();
    let (sql_err, sql_at) = until("SQL 39501", BOUND, || {
        let mut x = Writers {
            n: 1,
            seq: 10_000 + rand_seq(),
        };
        async move { refusal("SQL", x.sql().await, |e| e.contains("39501")) }
    })
    .await;
    let (redis_err, _) = until("Redis 39501", BOUND, || {
        let mut x = Writers {
            n: 1,
            seq: 20_000 + rand_seq(),
        };
        async move { refusal("Redis", x.redis().await, |e| e.contains("39501")) }
    })
    .await;
    let (mongo_err, _) = until("MongoDB NotWritablePrimary", BOUND, || {
        let mut x = Writers {
            n: 1,
            seq: 30_000 + rand_seq(),
        };
        async move {
            refusal("MongoDB", x.mongo().await, |e| {
                e.contains("10107") || e.contains("NotWritablePrimary")
            })
        }
    })
    .await;
    let (kafka_err, _) = until("Kafka NOT_LEADER_OR_FOLLOWER", BOUND, || {
        let mut x = Writers {
            n: 1,
            seq: 40_000 + rand_seq(),
        };
        async move {
            refusal("Kafka", x.kafka().await, |e| {
                e.starts_with("kafka error 6:")
            })
        }
    })
    .await;
    let (amqp_err, _) = until("the AMQP connection closed", BOUND, || {
        let ch = ch.clone();
        let amqp = &amqp;
        async move {
            if !amqp.status().connected() {
                return Some("the connection is closed".to_owned());
            }
            amqp_publish(&ch).await.err()
        }
    })
    .await;
    let all = cut.elapsed();
    println!("after the cut: SQL at {sql_at:?}: {sql_err}");
    println!("  Redis: {redis_err}");
    println!("  MongoDB: {mongo_err}");
    println!("  Kafka: {kafka_err}");
    println!("  AMQP: {amqp_err}");
    println!("  every protocol refused within {all:?} of the cut (bound {BOUND:?})");
    assert!(all <= BOUND + Duration::from_secs(5), "{all:?}");
    assert!(
        kafka_err.contains("39501"),
        "Kafka's answer names 39501: {kafka_err}"
    );
    // The counters are exported every 250 ms: wait for the refusals.
    let (refused, _) = until(
        "a proposal refused at the unit (sprig_gateway_fenced_proposals_total)",
        Duration::from_secs(3),
        || async {
            let mut sum = 0.0;
            for n in 1..=3 {
                sum += metric(n, "sprig_gateway_fenced_proposals_total")
                    .await
                    .unwrap_or(0.0);
            }
            (sum > 0.0).then_some(sum)
        },
    )
    .await;
    println!("  proposals refused at the unit on gw1-3: {refused} (gw1 before: {refused0})");

    // The controller is back: it confirms the lease before it grants.
    stack(&["cont", "controller"]);
    let back = Instant::now();
    let ((), sql_back) = until("SQL again", Duration::from_secs(15), || {
        let mut x = Writers {
            n: 1,
            seq: 50_000 + rand_seq(),
        };
        async move { x.sql().await.ok() }
    })
    .await;
    until("Redis again", Duration::from_secs(15), || {
        let mut x = Writers {
            n: 1,
            seq: 60_000 + rand_seq(),
        };
        async move { x.redis().await.ok() }
    })
    .await;
    until("MongoDB again", Duration::from_secs(15), || {
        let mut x = Writers {
            n: 1,
            seq: 70_000 + rand_seq(),
        };
        async move { x.mongo().await.ok() }
    })
    .await;
    until("Kafka again", Duration::from_secs(15), || {
        let mut x = Writers {
            n: 1,
            seq: 80_000 + rand_seq(),
        };
        async move { x.kafka().await.ok() }
    })
    .await;
    until("AMQP again", Duration::from_secs(15), || async move {
        amqp_open(1).await.ok().map(|_| ())
    })
    .await;
    println!(
        "after the controller resumed: SQL at {sql_back:?}, every protocol within {:?}",
        back.elapsed()
    );
    assert!(back.elapsed() <= Duration::from_secs(15));
}

/// A fresh key suffix per attempt (attempts may repeat a write).
fn rand_seq() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos() % 1_000))
}

/// Whether gateway `n` takes SQL writes yet (the tenant's unit elected).
async fn sql_ready(n: u64) -> Option<()> {
    let mut c = Conn::new(opts(n, Some(DB))).await.ok()?;
    let r = c.query_drop("SELECT 1").await.ok();
    let _ = c.disconnect().await;
    r
}
