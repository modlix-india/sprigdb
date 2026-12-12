//! The tenant's queues split by queue slot (N2 M15 step 6, SE1653), live on
//! three replicated gateways:
//!
//! 1. `qs_1_queues_split_by_queue_slot`: 24 durable queues get 20 messages
//!    each over AMQP 0-9-1 with publisher confirms, through every gateway,
//!    and a queue dead-letters into another. A publisher keeps publishing
//!    while the queues split three ways out of the tenant's unit
//!    (`shards:split` with `"object": "queues"`); the shards cover queue-slot
//!    ranges. Then more messages go in through every gateway, and every
//!    queue is drained: every confirmed message is there once, in order per
//!    publisher. A rejected message reaches the dead-letter queue (its
//!    outbox row is in its queue's shard unit, forwarded where that unit
//!    is led, SE1657). One shard splits again and the halves merge back,
//!    with a publish and a get on every queue and a dead letter after
//!    each. With `SPRIGDB_ENGINE_SHARD_LEADERS=spread` the shards are led
//!    on other nodes than the tenant's unit.
//!
//! 0. `qs_0_presplit_splits_the_queues_at_a_declare` (only with
//!    `SPRIG_LIVE_QS_PRESPLIT=1`, on a fresh stack of its own, as it leaves
//!    the queues split): with `placement.presplit` = 3 on the tenant, the
//!    first durable queue's declare splits the tenant's queues three ways
//!    by queue slot before it answers (SE1658); a second declare starts no
//!    job; messages go in and out through every gateway.
//!
//! Needs the local stack of `tools/live/stack.sh` with three gateways and
//! placement on, and a tenant made by `stack.sh tenant`:
//!
//! ```sh
//! SPRIG_LIVE_PLACEMENT=on SPRIGDB_ENGINE_INSECURE_CLUSTER=true tools/live/stack.sh up 3
//! tools/live/stack.sh tenant live
//! eval "$(tools/live/stack.sh env live | sed "s/=\(.*\)/='\1'/; s/^/export /")"
//! cargo test -p sprig-gateway --test queue_shards_live -- --ignored --nocapture
//! ```
//!
//! With `SPRIGDB_ENGINE_SHARD_LEADERS=spread SPRIGDB_ENGINE_REMOTE_PARTICIPANT=on
//! SPRIGDB_ENGINE_GLOBAL_SNAPSHOT=on` on the stack the shards' leaders spread
//! over the nodes and each queue's owner runs where its shard is led (the
//! other gateways relay to it over `QueuePeer`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::print_stdout,
    missing_docs
)]

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use lapin::options::{
    BasicAckOptions, BasicGetOptions, BasicPublishOptions, BasicRejectOptions,
    ConfirmSelectOptions, QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::types::{AMQPValue, FieldTable, ShortString};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties};
use serde_json::{Value, json};
use sprig_meta::{EtcdConfig, EtcdStore, MetaStore, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const NODES: u64 = 3;
/// Queues in the test.
const QUEUES: usize = 24;
/// Messages per queue before the split.
const PRE: usize = 20;
/// Queue slots (`sprig_engine::shards::rules::QUEUE_SLOTS`).
const SLOTS: u64 = 1024;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: see the module's doc"))
}

async fn tenant_id() -> u64 {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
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

fn http_addr(n: u64) -> String {
    var(&format!("SPRIG_LIVE_GW{n}_HTTP"))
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

/// `POST /admin/v1/engine/shards:<action>` on any gateway, retried on 409
/// (another node leads, a job is busy) for 60 s.
async fn shards(action: &str, body: &Value) -> Value {
    let t0 = Instant::now();
    let mut n = 1;
    loop {
        let (st, v) = http(
            "POST",
            &http_addr(n),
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

/// `shards:list` from the node that answers with the most jobs.
async fn list(tenant: u64) -> Value {
    let mut best = Value::Null;
    let size = |v: &Value| v["jobs"].as_array().map_or(0, Vec::len);
    for n in 1..=NODES {
        let (st, v) = http(
            "POST",
            &http_addr(n),
            "/admin/v1/engine/shards:list",
            Some(&json!({"tenant": tenant})),
        )
        .await;
        if st == 200 && size(&v) >= size(&best) {
            best = v;
        }
    }
    best
}

/// Job `job` once retired everywhere it ran (60 s).
async fn retired(tenant: u64, job: u64) {
    let t0 = Instant::now();
    loop {
        let mine: Vec<Value> = list(tenant).await["jobs"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|j| j["job"].as_u64() == Some(job))
            .collect();
        if !mine.is_empty() && mine.iter().all(|j| j["phase"] == "retired") {
            return;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "job {job} didn't cut over: {mine:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The tenant's queues' entry in `shards:list`.
async fn queue_shards(tenant: u64) -> Vec<(u64, [u64; 2])> {
    list(tenant).await["objects"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .find(|o| o.get("queues").is_some())
        .unwrap_or_else(|| panic!("no queues in shards:list"))["map"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|r| {
            (
                r["shard"].as_u64().unwrap(),
                [
                    r["queue_slots"][0].as_u64().unwrap(),
                    r["queue_slots"][1].as_u64().unwrap(),
                ],
            )
        })
        .collect()
}

fn qname(i: usize) -> String {
    format!("qs_{i}")
}

fn short(s: &str) -> ShortString {
    s.into()
}

/// A connection to gateway `n`'s AMQP listener, vhost `/`.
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

/// A channel in confirm mode on `c`.
async fn confirming(c: &Connection) -> Channel {
    let ch = c.create_channel().await.unwrap();
    ch.confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    ch
}

/// Publishes `body` to queue `q` and waits for its confirm: `true` once
/// the broker acknowledged it.
async fn publish(ch: &Channel, q: &str, body: &str) -> Result<bool, String> {
    let c = ch
        .basic_publish(
            short(""),
            short(q),
            BasicPublishOptions::default(),
            body.as_bytes(),
            BasicProperties::default().with_delivery_mode(2),
        )
        .await
        .map_err(|e| e.to_string())?
        .await
        .map_err(|e| e.to_string())?;
    Ok(matches!(c, Confirmation::Ack(_)))
}

/// Publishes with retries for 60 s (an owner moving answers 39260 and the
/// channel closes): a fresh connection and channel each time.
async fn publish_sure(gw: u64, q: &str, body: &str) {
    let t0 = Instant::now();
    loop {
        let c = amqp(gw).await;
        let ch = confirming(&c).await;
        let r = publish(&ch, q, body).await;
        let _ = c.close(0, short("done")).await;
        match r {
            Ok(true) => return,
            other => assert!(
                t0.elapsed() < Duration::from_secs(60),
                "publish {body} to {q} via gw{gw}: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every message of queue `q` (`basic.get` with acks until empty).
async fn drain(ch: &Channel, q: &str) -> Vec<String> {
    let mut out = Vec::new();
    loop {
        let got = ch
            .basic_get(short(q), BasicGetOptions { no_ack: false })
            .await
            .unwrap_or_else(|e| panic!("basic.get {q}: {e}"));
        let Some(m) = got else {
            return out;
        };
        out.push(String::from_utf8_lossy(&m.delivery.data).into_owned());
        m.delivery.ack(BasicAckOptions::default()).await.unwrap();
    }
}

/// A dead letter: `body` published to `qs_dl` through gateway `gw`, rejected
/// in its queue's shard, and found in `qs_dlq` (its outbox row in the
/// shard's own outbox part, SE1657).
async fn dead_letter(gw: u64, body: &str) {
    publish_sure(gw, "qs_dl", body).await;
    let c = amqp(gw).await;
    let ch = c.create_channel().await.unwrap();
    let t0 = Instant::now();
    let m = loop {
        if let Some(m) = ch
            .basic_get(short("qs_dl"), BasicGetOptions { no_ack: false })
            .await
            .unwrap()
        {
            break m;
        }
        assert!(t0.elapsed() < Duration::from_secs(20), "qs_dl empty");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(&*m.delivery.data, body.as_bytes());
    m.delivery
        .reject(BasicRejectOptions { requeue: false })
        .await
        .unwrap();
    let t0 = Instant::now();
    loop {
        let got = drain(&ch, "qs_dlq").await;
        if !got.is_empty() {
            assert_eq!(got, vec![body.to_owned()]);
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "no dead letter for {body}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let _ = c.close(0, short("done")).await;
    println!("queues: dead letter {body} reached qs_dlq");
}

/// One message published to every queue through each gateway in turn, then
/// every queue drained: each holds exactly its message.
async fn round(tag: &str) {
    for i in 0..QUEUES {
        let gw = u64::try_from(i).unwrap() % NODES + 1;
        publish_sure(gw, &qname(i), &format!("{tag}-{i}")).await;
    }
    let c = amqp(1).await;
    let ch = c.create_channel().await.unwrap();
    for i in 0..QUEUES {
        assert_eq!(
            drain(&ch, &qname(i)).await,
            vec![format!("{tag}-{i}")],
            "{tag}"
        );
    }
    let _ = c.close(0, short("done")).await;
}

fn slots_cover(map: &[(u64, [u64; 2])], ways: usize) {
    assert_eq!(map.len(), ways, "{map:?}");
    assert_eq!(map[0].1[0], 0, "{map:?}");
    assert_eq!(map[ways - 1].1[1], SLOTS - 1, "{map:?}");
    for w in map.windows(2) {
        assert_eq!(w[0].1[1] + 1, w[1].1[0], "{map:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs the 3-gateway stack, SPRIG_LIVE_* and SPRIG_LIVE_QS_PRESPLIT=1 (see the module doc)"]
async fn qs_0_presplit_splits_the_queues_at_a_declare() {
    if std::env::var("SPRIG_LIVE_QS_PRESPLIT").as_deref() != Ok("1") {
        println!("queues: presplit skipped (SPRIG_LIVE_QS_PRESPLIT=1 on a fresh stack runs it)");
        return;
    }
    let tenant = tenant_id().await;
    let body = json!({
        "scope": format!("tenant:{}", var("SPRIG_LIVE_TENANT")),
        "value_text": "3",
        "reason": "queue_shards_live",
    });
    let (st, v) = http(
        "PUT",
        &http_addr(1),
        "/admin/v1/settings/placement.presplit",
        Some(&body),
    )
    .await;
    assert!(st == 200 || st == 201, "placement.presplit: {st} {v}");
    // The setting reaches the gateways' caches.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let jobs = |l: &Value| l["jobs"].as_array().map_or(0, Vec::len);
    let before = jobs(&list(tenant).await);
    let c1 = amqp(1).await;
    let ch = c1.create_channel().await.unwrap();
    let durable = QueueDeclareOptions {
        durable: true,
        ..QueueDeclareOptions::default()
    };
    let t0 = Instant::now();
    ch.queue_declare(short("qs_p1"), durable, FieldTable::default())
        .await
        .unwrap();
    let took = t0.elapsed();
    let map = queue_shards(tenant).await;
    println!("queues: presplit at the first declare ({took:?}): {map:?}");
    slots_cover(&map, 3);
    let after = jobs(&list(tenant).await);
    assert!(after > before, "no presplit job");
    ch.queue_declare(short("qs_p2"), durable, FieldTable::default())
        .await
        .unwrap();
    assert_eq!(
        jobs(&list(tenant).await),
        after,
        "a second declare started a job"
    );
    for gw in 1..=NODES {
        for q in ["qs_p1", "qs_p2"] {
            publish_sure(gw, q, &format!("p{gw}")).await;
        }
    }
    let c3 = amqp(3).await;
    let get = c3.create_channel().await.unwrap();
    for q in ["qs_p1", "qs_p2"] {
        let got = drain(&get, q).await;
        assert_eq!(got, vec!["p1", "p2", "p3"], "{q}");
        get.queue_delete(short(q), QueueDeleteOptions::default())
            .await
            .unwrap();
    }
    let _ = c1.close(0, short("done")).await;
    let _ = c3.close(0, short("done")).await;
    println!("queues: presplit done");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs the 3-gateway stack and SPRIG_LIVE_* (see the module doc)"]
async fn qs_1_queues_split_by_queue_slot() {
    let tenant = tenant_id().await;
    let c1 = amqp(1).await;
    let ch = c1.create_channel().await.unwrap();
    let durable = QueueDeclareOptions {
        durable: true,
        ..QueueDeclareOptions::default()
    };
    for name in (0..QUEUES)
        .map(qname)
        .chain(["qs_dl".into(), "qs_dlq".into()])
    {
        let _ = ch
            .queue_delete(short(&name), QueueDeleteOptions::default())
            .await;
    }
    let ch = c1.create_channel().await.unwrap();
    for i in 0..QUEUES {
        ch.queue_declare(short(&qname(i)), durable, FieldTable::default())
            .await
            .unwrap();
    }
    ch.queue_declare(short("qs_dlq"), durable, FieldTable::default())
        .await
        .unwrap();
    let mut args = FieldTable::default();
    args.insert(
        short("x-dead-letter-exchange"),
        AMQPValue::LongString("".into()),
    );
    args.insert(
        short("x-dead-letter-routing-key"),
        AMQPValue::LongString("qs_dlq".into()),
    );
    ch.queue_declare(short("qs_dl"), durable, args)
        .await
        .unwrap();
    // Before: PRE messages per queue through every gateway.
    let mut chans = Vec::new();
    let mut conns = Vec::new();
    for n in 1..=NODES {
        let c = amqp(n).await;
        chans.push(confirming(&c).await);
        conns.push(c);
    }
    let t0 = Instant::now();
    for k in 0..PRE {
        for i in 0..QUEUES {
            let ch = &chans[(i + k) % chans.len()];
            assert_eq!(publish(ch, &qname(i), &format!("pre-{k}")).await, Ok(true));
        }
    }
    println!(
        "queues: {} messages in {:?} before the split",
        PRE * QUEUES,
        t0.elapsed()
    );
    // A publisher through gateway 2 during the split: what it had confirmed
    // must be there after.
    let stop = Arc::new(AtomicBool::new(false));
    let confirmed: Arc<Mutex<Vec<(usize, String)>>> = Arc::default();
    let bg = {
        let stop = Arc::clone(&stop);
        let confirmed = Arc::clone(&confirmed);
        tokio::spawn(async move {
            let mut k = 0usize;
            let mut errors = 0u32;
            while !stop.load(Ordering::Relaxed) {
                let c = amqp(2).await;
                let ch = confirming(&c).await;
                while !stop.load(Ordering::Relaxed) {
                    let i = k % QUEUES;
                    let body = format!("bg-{k}");
                    k += 1;
                    match publish(&ch, &qname(i), &body).await {
                        Ok(true) => confirmed.lock().unwrap().push((i, body)),
                        Ok(false) => errors += 1,
                        Err(_) => {
                            errors += 1;
                            break;
                        }
                    }
                }
                let _ = c.close(0, short("done")).await;
            }
            (k, errors)
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let t0 = Instant::now();
    let r = shards(
        "split",
        &json!({"tenant": tenant, "object": "queues", "ways": 3}),
    )
    .await;
    let job = r["job"].as_u64().unwrap();
    retired(tenant, job).await;
    let map = queue_shards(tenant).await;
    println!("queues: split 3 ways in {:?}: {map:?}", t0.elapsed());
    slots_cover(&map, 3);
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.store(true, Ordering::Relaxed);
    let (sent, errors) = bg.await.unwrap();
    let confirmed = std::mem::take(&mut *confirmed.lock().unwrap());
    println!(
        "queues: background publisher sent {sent}, {} confirmed, {errors} refused or cut",
        confirmed.len()
    );
    assert!(!confirmed.is_empty());
    // After: more through every gateway (the owners now run where each
    // queue's shard is led).
    for k in 0..10 {
        for i in 0..QUEUES {
            let gw = u64::try_from(i + k).unwrap() % NODES + 1;
            publish_sure(gw, &qname(i), &format!("post-{k}")).await;
        }
    }
    // Every queue drained: each confirmed message once, in publish order.
    let c3 = amqp(3).await;
    let get = c3.create_channel().await.unwrap();
    let mut bg_want: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for (i, b) in confirmed {
        bg_want.entry(i).or_default().push(b);
    }
    let mut total = 0;
    for i in 0..QUEUES {
        let got = drain(&get, &qname(i)).await;
        total += got.len();
        let mut seen = HashSet::new();
        for b in &got {
            assert!(
                seen.insert(b.clone()),
                "{} holds {b} twice: {got:?}",
                qname(i)
            );
        }
        let pre: Vec<String> = got
            .iter()
            .filter(|b| b.starts_with("pre-"))
            .cloned()
            .collect();
        assert_eq!(
            pre,
            (0..PRE).map(|k| format!("pre-{k}")).collect::<Vec<_>>(),
            "{}",
            qname(i)
        );
        let post: Vec<String> = got
            .iter()
            .filter(|b| b.starts_with("post-"))
            .cloned()
            .collect();
        assert_eq!(
            post,
            (0..10).map(|k| format!("post-{k}")).collect::<Vec<_>>(),
            "{}",
            qname(i)
        );
        for b in bg_want.get(&i).into_iter().flatten() {
            assert!(seen.contains(b), "{} lost confirmed {b}", qname(i));
        }
    }
    println!("queues: drained {total} messages, every confirmed one once");
    // A dead letter: rejected in its queue's shard, routed by that shard's
    // own outbox part into the dead-letter queue (SE1657).
    dead_letter(1, "dead-1").await;
    round("r1").await;
    // One shard splits again, then its halves merge back.
    let s0 = map[0].0;
    let r = shards("split", &json!({"tenant": tenant, "shard": s0, "ways": 2})).await;
    retired(tenant, r["job"].as_u64().unwrap()).await;
    let map2 = queue_shards(tenant).await;
    slots_cover(&map2, 4);
    println!("queues: shard {s0} split again: {map2:?}");
    round("r2").await;
    dead_letter(2, "dead-2").await;
    let (a, b) = (map2[0].0, map2[1].0);
    let r = shards("merge", &json!({"tenant": tenant, "shards": [a, b]})).await;
    retired(tenant, r["job"].as_u64().unwrap()).await;
    let map3 = queue_shards(tenant).await;
    slots_cover(&map3, 3);
    println!("queues: shards {a} and {b} merged: {map3:?}");
    round("r3").await;
    dead_letter(3, "dead-3").await;
    for name in (0..QUEUES)
        .map(qname)
        .chain(["qs_dl".into(), "qs_dlq".into()])
    {
        get.queue_delete(short(&name), QueueDeleteOptions::default())
            .await
            .unwrap();
    }
    for c in conns {
        let _ = c.close(0, short("done")).await;
    }
    let _ = c1.close(0, short("done")).await;
    let _ = c3.close(0, short("done")).await;
    println!("queues: done");
}
