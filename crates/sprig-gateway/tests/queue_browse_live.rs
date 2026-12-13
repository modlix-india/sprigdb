//! SQL reads of a queue's messages on a node that holds no copy of the
//! queue's unit (SE1659), live on four replicated gateways with placement
//! on and the balancer off: the tenant's unit lives on three voters, so one
//! node holds none of it. With `replication.sessions_anywhere` on, a SQL
//! session on that node runs there, and its reads of a queue's messages
//! (`sprig.mq_browse`, `sprig.mq_info`, the queue read as a table) go to
//! the gateway where the queue's unit is led (`QueuePeer.Browse`). Before
//! SE1659 they read the node's own store and found nothing.
//!
//! `qb_1_sql_reads_of_a_queue_agree_on_every_gateway`: six durable queues
//! get 40 messages each with publisher confirms; an AMQP channel holds 5
//! of queue 0's unacknowledged. Through each gateway, `mq_browse` and
//! `SELECT seq, body FROM mq.<queue>` give the 40 messages, the same on
//! every gateway, and `mq_info` of queue 0 gives 35 ready and 5 unacked.
//! Then the tenant's queues split three ways (`shards:split`, object
//! `queues`), and the same holds again. With
//! `SPRIGDB_ENGINE_SHARD_LEADERS=spread` the shards are led on other nodes
//! than the tenant's unit. Last, every queue shard moves off one of the
//! tenant's voters (not its home) to the spare node (`start_move_unit`; new
//! shards have descriptors of their own with `SPRIGDB_ENGINE_SHARD_PLACEMENT=own`):
//! that node then holds the tenant's unit but no copy of any queue's unit,
//! and its reader sessions (`mq@replica`, served on it) and, with spread
//! units and sessions anywhere, its ordinary sessions read the queues
//! there. Every check runs through ordinary and reader sessions on every
//! gateway.
//!
//! After the move each queue takes [`AFTER_MOVE`] more publishes, read at
//! once and again after the stale-replica sweep (SE2255). The spare node
//! holds no copy of the tenant's unit, so it can't load the tenant's
//! catalog: a queue shard led there refused every publish (SE2257). Each
//! moved queue shard must be led on a node holding a copy of the tenant's
//! unit, and each queue's first publish after the move must be confirmed
//! within [`FIRST_CONFIRM`] (SE2390).
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_SHARD_PLACEMENT=own SPRIGDB_ENGINE_SESSIONS_ANYWHERE=on \
//!   SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test queue_browse_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    clippy::many_single_char_names,
    missing_docs
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use lapin::options::{BasicGetOptions, BasicPublishOptions, ConfirmSelectOptions};
use lapin::options::{QueueDeclareOptions, QueueDeleteOptions};
use lapin::types::{FieldTable, ShortString};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};
use serde_json::{Value, json};
use sprig_catalog::units;
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const IGNORE: &str = "live: tools/live/stack.sh up 4 with placement on, sessions anywhere on, balancer off, and a tenant";
const NODES: u64 = 4;
const QUEUES: usize = 6;
const MSGS: usize = 40;
const HELD: usize = 5;
/// Messages per queue published after the move.
const AFTER_MOVE: usize = 3;
/// The longest wait for a queue's first confirmed publish after its shard
/// moved (SE2390; before it, none came within 30 s: SE2257).
const FIRST_CONFIRM: Duration = Duration::from_secs(10);

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

fn qname(i: usize) -> String {
    format!("qb_{i}")
}

fn short(s: &str) -> ShortString {
    s.into()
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

async fn tenant_id(global: &dyn MetaStore) -> u64 {
    let tenant = var("SPRIG_LIVE_TENANT");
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
            && r.body.name == tenant
        {
            return r.body.tenant_id;
        }
    }
    panic!("no tenant {tenant} in the directory");
}

async fn http(method: &str, addr: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let b = body.map(Value::to_string).unwrap_or_default();
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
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

/// `POST /admin/v1/engine/shards:<action>`, retried on 409 for 60 s.
async fn shards(action: &str, body: &Value) -> Value {
    let t0 = Instant::now();
    let mut n = 1;
    loop {
        let (st, v) = http(
            "POST",
            &var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
            &format!("/admin/v1/engine/shards:{action}"),
            Some(body),
        )
        .await;
        if st == 200 {
            return v;
        }
        assert!(
            st != 400 && t0.elapsed() < Duration::from_secs(60),
            "shards:{action} {body}: {st} {v}"
        );
        n = n % NODES + 1;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Job `job` once retired on every node that answers about it (60 s).
async fn retired(tenant: u64, job: u64) {
    let t0 = Instant::now();
    loop {
        let mut seen = 0;
        let mut done = 0;
        for n in 1..=NODES {
            let (st, v) = http(
                "POST",
                &var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
                "/admin/v1/engine/shards:list",
                Some(&json!({"tenant": tenant})),
            )
            .await;
            if st != 200 {
                continue;
            }
            for j in v["jobs"].as_array().cloned().unwrap_or_default() {
                if j["job"].as_u64() == Some(job) {
                    seen += 1;
                    done += usize::from(j["phase"] == "retired");
                }
            }
        }
        if seen > 0 && seen == done {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "job {job} didn't cut over"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The shards the tenant's queues are in (`shards:list`).
async fn queue_shards(tenant: u64) -> Vec<u32> {
    let (_, v) = http(
        "POST",
        &var("SPRIG_LIVE_GW1_HTTP"),
        "/admin/v1/engine/shards:list",
        Some(&json!({"tenant": tenant})),
    )
    .await;
    v["objects"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .find(|o| o.get("queues").is_some())
        .unwrap_or_else(|| panic!("no queues in shards:list: {v}"))["map"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|r| u32::try_from(r["shard"].as_u64().unwrap()).unwrap())
        .collect()
}

async fn amqp(n: u64) -> Connection {
    let url = format!(
        "amqp://{}:{}@{}/%2f",
        var("SPRIG_LIVE_USER"),
        var("SPRIG_LIVE_PASSWORD"),
        var(&format!("SPRIG_LIVE_GW{n}_AMQP"))
    );
    let t0 = Instant::now();
    loop {
        match Connection::connect(&url, ConnectionProperties::default()).await {
            Ok(c) => return c,
            Err(e) => {
                assert!(
                    t0.elapsed() < Duration::from_secs(30),
                    "amqp login on gw{n}: {e}"
                );
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    }
}

async fn publish(ch: &Channel, q: &str, body: &str) -> bool {
    let c = ch
        .basic_publish(
            short(""),
            short(q),
            BasicPublishOptions::default(),
            body.as_bytes(),
            BasicProperties::default().with_delivery_mode(2),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    matches!(c, Confirmation::Ack(_))
}

/// [`publish`] until it is confirmed (a queue's unit may be changing
/// leaders right after a move): up to 30 s. Returns how long it took.
async fn publish_sure(ch: &Channel, q: &str, body: &str) -> Duration {
    let t0 = Instant::now();
    while !publish(ch, q, body).await {
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "{body} not confirmed"
        );
        println!("queues: {body} not confirmed; publishing again");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    t0.elapsed()
}

/// Which node leads each of `units`, as gateway `n`'s units report says
/// (`None`: not listed there, or no leader known).
async fn leaders(n: u64, units: &[u64]) -> Vec<(u64, Option<u64>)> {
    let (_, rep) = http(
        "GET",
        &var(&format!("SPRIG_LIVE_GW{n}_HTTP")),
        "/admin/v1/engine/units",
        None,
    )
    .await;
    let all = rep["units"].as_array().cloned().unwrap_or_default();
    units
        .iter()
        .map(|u| {
            let l = all
                .iter()
                .find(|x| x["unit"].as_u64() == Some(*u))
                .and_then(|x| x["leader"].as_u64());
            (*u, l)
        })
        .collect()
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

/// `q`'s rows through gateway `n`, each column as text, retried for 60 s
/// while the cluster settles (each new error printed).
async fn rows(n: u64, db: &str, q: &str) -> Vec<Vec<String>> {
    let t0 = Instant::now();
    let mut last = String::new();
    loop {
        let r = match Conn::new(opts(n, db)).await {
            Ok(mut c) => {
                let r = c.query::<mysql_async::Row, _>(q).await;
                let _ = c.disconnect().await;
                r
            }
            Err(e) => Err(e),
        };
        match r {
            Ok(rs) => {
                return rs
                    .into_iter()
                    .map(|row| {
                        (0..row.len())
                            .map(|i| match row.as_ref(i) {
                                Some(mysql_async::Value::Bytes(b)) => {
                                    String::from_utf8_lossy(b).into_owned()
                                }
                                Some(mysql_async::Value::Int(v)) => v.to_string(),
                                Some(mysql_async::Value::UInt(v)) => v.to_string(),
                                Some(v) => format!("{v:?}"),
                                None => String::new(),
                            })
                            .collect()
                    })
                    .collect();
            }
            Err(e) => {
                let msg = code(&e);
                if msg != last {
                    println!("gw{n} {db}: {q}: {msg}");
                    last = msg;
                }
                assert!(
                    t0.elapsed() < Duration::from_secs(60),
                    "gw{n} {db}: {q}: {last}"
                );
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    }
}

/// The checks of one phase, through every gateway.
async fn check_all(phase: &str, expect: &[Vec<String>]) {
    // Ordinary sessions (they stay on their node only with sessions
    // anywhere, spread units and a copy of the tenant's unit), then reader
    // sessions (served on their node whenever it holds a copy of the
    // tenant's unit).
    for (n, db) in (1..=NODES)
        .map(|n| (n, ""))
        .chain((1..=NODES).map(|n| (n, "mq@replica")))
    {
        for (i, want) in expect.iter().enumerate() {
            let q = qname(i);
            let t0 = Instant::now();
            let browse: Vec<String> = rows(n, db, &format!("CALL sprig.mq_browse('{q}', 1000)"))
                .await
                .into_iter()
                .map(|r| r[1].clone())
                .collect();
            let table: Vec<String> = rows(n, db, &format!("SELECT seq, body FROM mq.{q}"))
                .await
                .into_iter()
                .map(|r| r[1].clone())
                .collect();
            assert_eq!(
                &browse,
                want,
                "{phase}: gw{n} {db}: mq_browse('{q}') gave {} messages, want {}",
                browse.len(),
                want.len()
            );
            assert_eq!(
                &table,
                want,
                "{phase}: gw{n} {db}: SELECT FROM mq.{q} gave {} rows, want {}",
                table.len(),
                want.len()
            );
            if i == 0 {
                let info = rows(n, db, &format!("CALL sprig.mq_info('{q}')")).await;
                let (ready, unacked) = (info[0][0].clone(), info[0][1].clone());
                println!(
                    "{phase}: gw{n} {db}: {q} browse {} table {} ready {ready} unacked {unacked} ({:?})",
                    browse.len(),
                    table.len(),
                    t0.elapsed()
                );
                assert_eq!(
                    (ready.as_str(), unacked.as_str()),
                    (
                        (want.len() - HELD).to_string().as_str(),
                        HELD.to_string().as_str()
                    ),
                    "{phase}: gw{n} {db}: mq_info('{q}') ready/unacked"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4 with placement on, sessions anywhere on, balancer off, and a tenant"]
async fn qb_1_sql_reads_of_a_queue_agree_on_every_gateway() {
    let (global, dc) = stores().await;
    let tenant = tenant_id(global.as_ref()).await;
    println!(
        "queues: sessions anywhere {:?}, shard leaders {:?}",
        std::env::var("SPRIGDB_ENGINE_SESSIONS_ANYWHERE").ok(),
        std::env::var("SPRIGDB_ENGINE_SHARD_LEADERS").ok()
    );
    let c1 = amqp(1).await;
    let ch = c1.create_channel().await.unwrap();
    for i in 0..QUEUES {
        let _ = ch
            .queue_delete(short(&qname(i)), QueueDeleteOptions::default())
            .await;
    }
    let ch = c1.create_channel().await.unwrap();
    ch.confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    let durable = QueueDeclareOptions {
        durable: true,
        ..QueueDeclareOptions::default()
    };
    let mut expect = Vec::new();
    for i in 0..QUEUES {
        ch.queue_declare(short(&qname(i)), durable, FieldTable::default())
            .await
            .unwrap();
        let mut bodies = Vec::new();
        for k in 0..MSGS {
            let body = format!("q{i}-m{k}");
            assert!(publish(&ch, &qname(i), &body).await, "{body} not confirmed");
            bodies.push(body);
        }
        expect.push(bodies);
    }
    let d = units::read(dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("a descriptor");
    let spare: Vec<u64> = (1..=NODES).filter(|n| !d.voters.contains(n)).collect();
    println!(
        "queues: tenant {tenant}: voters {:?}; no copy of the tenant's unit on {spare:?}",
        d.voters
    );
    assert!(!spare.is_empty(), "every node holds a copy: {d:?}");

    // HELD of queue 0's messages delivered and held, unacknowledged.
    let hold = |c: Connection| async move {
        let ch = c.create_channel().await.unwrap();
        for _ in 0..HELD {
            let got = ch
                .basic_get(short(&qname(0)), BasicGetOptions { no_ack: false })
                .await
                .unwrap();
            assert!(got.is_some(), "queue 0 empty");
        }
        (c, ch)
    };
    let (hc, hch) = hold(amqp(2).await).await;
    check_all("whole", &expect).await;
    // Back to the queue before the split (an owner move would requeue
    // them at a time of its own).
    let _ = hch.close(0, short("done")).await;
    let _ = hc.close(0, short("done")).await;

    let t0 = Instant::now();
    let r = shards(
        "split",
        &json!({"tenant": tenant, "object": "queues", "ways": 3}),
    )
    .await;
    retired(tenant, r["job"].as_u64().unwrap()).await;
    println!("queues: split 3 ways in {:?}", t0.elapsed());
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (hc, hch) = hold(amqp(3).await).await;
    check_all("split", &expect).await;
    let _ = hch.close(0, short("done")).await;
    let _ = hc.close(0, short("done")).await;

    // Every queue shard moves off one of the tenant's voters (not its
    // home) to the spare node: that voter then holds the tenant's unit but
    // no copy of any queue's unit, and its sessions read the queues there.
    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let m = *d.voters.iter().find(|v| **v != d.home).unwrap();
    let to = spare[0];
    let shards = queue_shards(tenant).await;
    println!("queues: moving queue shards {shards:?} off node {m} to node {to}");
    for &s in &shards {
        let u = sprig_engine::shards::shard_unit(tenant, s).unwrap().0;
        let t0 = Instant::now();
        loop {
            match units::start_move_unit(dc.as_ref(), tenant, u, m, to, "test: SE1659").await {
                Ok(_) => break,
                Err(e) => {
                    assert!(
                        t0.elapsed() < Duration::from_secs(60),
                        "move of unit {u}: {e}"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    }
    let t0 = Instant::now();
    for &s in &shards {
        let u = sprig_engine::shards::shard_unit(tenant, s).unwrap().0;
        loop {
            let d = units::read_unit(dc.as_ref(), tenant, u)
                .await
                .unwrap()
                .unwrap();
            if d.moving.is_none() && d.voters.contains(&to) && !d.voters.contains(&m) {
                break;
            }
            assert!(
                t0.elapsed() < Duration::from_secs(180),
                "unit {u} didn't move: {d:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    println!("queues: moved in {:?}", t0.elapsed());
    // What node `m` still holds of the moved units (its own Raft view):
    // a replica that left, if not dropped yet, no longer follows commits.
    let moved: Vec<u64> = shards
        .iter()
        .map(|&s| sprig_engine::shards::shard_unit(tenant, s).unwrap().0)
        .collect();
    let (st, rep) = http(
        "GET",
        &var(&format!("SPRIG_LIVE_GW{m}_HTTP")),
        "/admin/v1/engine/units",
        None,
    )
    .await;
    println!(
        "queues: node {m}'s units report: {st}, {} units",
        rep["units"].as_array().map_or(0, Vec::len)
    );
    for u in rep["units"].as_array().cloned().unwrap_or_default() {
        if u["unit"].as_u64().is_some_and(|x| moved.contains(&x)) {
            println!(
                "queues: node {m} still holds unit {}: voters {} learners {} leader {} applied {}",
                u["unit"], u["voters"], u["learners"], u["leader"], u["applied"]
            );
        }
    }
    // Where the moved shards are led: node `to` holds no copy of the
    // tenant's unit, so none of them may be led there (SE2390).
    let d = units::read(dc.as_ref(), tenant).await.unwrap().unwrap();
    let led = leaders(to, &moved).await;
    println!(
        "queues: moved shards' leaders {led:?} (tenant voters {:?}, read copies {:?})",
        d.voters, d.learners
    );
    // Messages published after the move (SE2255): node `m`'s reads must
    // see them, not its left replica's copy. Each queue's first one is
    // confirmed within FIRST_CONFIRM (SE2390; SE2257 saw none in 30 s).
    let mut waits = Vec::new();
    for (i, bodies) in expect.iter_mut().enumerate() {
        for k in MSGS..MSGS + AFTER_MOVE {
            let body = format!("q{i}-m{k}");
            let w = publish_sure(&ch, &qname(i), &body).await;
            if k == MSGS {
                waits.push(w);
            }
            bodies.push(body);
        }
    }
    println!(
        "queues: first confirm after the move, ms per queue: {:?}",
        waits.iter().map(Duration::as_millis).collect::<Vec<_>>()
    );
    let slowest = waits.iter().max().copied().unwrap_or_default();
    assert!(
        slowest <= FIRST_CONFIRM,
        "a queue's first publish after the move took {slowest:?} to be confirmed"
    );
    // Every moved shard led where the tenant's unit is, within
    // FIRST_CONFIRM of now.
    let t0 = Instant::now();
    loop {
        let led = leaders(to, &moved).await;
        let off: Vec<_> = led
            .iter()
            .filter(|(_, l)| l.is_none_or(|l| !d.holds(l)))
            .collect();
        if off.is_empty() {
            println!("queues: moved shards led where the tenant's unit is: {led:?}");
            break;
        }
        assert!(
            t0.elapsed() < FIRST_CONFIRM,
            "queue shard units led on no node with a copy of the tenant's unit (voters {:?}, read copies {:?}): {off:?}",
            d.voters,
            d.learners
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // At once (node `m`'s left replicas may not be dropped yet), then after
    // the stale-replica sweep (every 10 s).
    let (hc, hch) = hold(amqp(1).await).await;
    check_all("moved", &expect).await;
    tokio::time::sleep(Duration::from_secs(12)).await;
    check_all("swept", &expect).await;
    let _ = hch.close(0, short("done")).await;
    let _ = hc.close(0, short("done")).await;
    let _ = c1.close(0, short("done")).await;
    println!("queues: done");
}
