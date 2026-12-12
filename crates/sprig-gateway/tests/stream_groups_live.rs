//! SE1652 (N2 M15 step 5): partition groups placed on their own. On four
//! replicated gateways with placement on, `SPRIGDB_ENGINE_STREAM_GROUPS=4`
//! and `SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own`, a stream of 8
//! partitions is written over Kafka; each of the tenant's four partition
//! groups gets a descriptor of its own (a copy of the tenant's, led where
//! it already was); one group's replica moves to the node that holds no
//! copy of the tenant's unit and that node becomes its home. With no copy
//! of the tenant there (its catalog), the group is led by one of its voters
//! that is a voter of the tenant and writes go on; once one of the tenant's
//! own voters moves there, Kafka Metadata names it as the leader of that
//! group's partitions (and only those), and a group homed on the node the
//! tenant left is led by a tenant voter. The other groups stay where they
//! were, and every record produced before, between and after reads back
//! once, in order, from each partition's leader. The stack runs with
//! `balancer.mode = off` (live.sh `PRE`), so
//! only the test moves units.
//!
//! ```sh
//! export SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own SPRIGDB_ENGINE_STREAM_GROUPS=4 \
//!        SPRIGDB_ENGINE_INSECURE_CLUSTER=true
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 4
//! tools/live/stack.sh tenant live
//! tools/live/stack.sh ctl settings set balancer.mode off --scope dc:dc-a --reason test --yes
//! eval "$(tools/live/stack.sh env live | sed 's/^/export /')"
//! cargo test -p sprig-gateway --test stream_groups_live -- --ignored --nocapture
//! ```
//!
//! Works in the database `sgp_db`, dropped at the start and kept at the end
//! for inspection.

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

use std::collections::BTreeMap;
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
use tokio::net::TcpStream;

const IGNORE: &str = "live: tools/live/stack.sh up 4 with placement on, \
     SPRIGDB_ENGINE_STREAM_GROUPS=4 and SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own, and a tenant";
const DB: &str = "sgp_db";
const GROUPS: u32 = 4;
const PARTS: i32 = 8;
const PER: usize = 50;

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set ({IGNORE})"))
}

struct Env {
    global: Arc<dyn MetaStore>,
    dc: Arc<dyn MetaStore>,
    tenant: String,
    user: String,
    password: String,
    /// Per gateway: its MySQL and Kafka addresses.
    gw: BTreeMap<u64, (String, String)>,
}

async fn env() -> Env {
    let cfg = EtcdConfig::new(vec![var("SPRIG_LIVE_ETCD")]);
    let dc_id = sprig_common::ids::DcId::new(
        std::env::var("SPRIG_LIVE_DC").unwrap_or_else(|_| "dc-a".into()),
    )
    .unwrap();
    let global: Arc<dyn MetaStore> =
        Arc::new(EtcdStore::connect(Tier::Global, &cfg).await.unwrap());
    let dc: Arc<dyn MetaStore> = Arc::new(EtcdStore::connect(Tier::Dc(dc_id), &cfg).await.unwrap());
    let mut gw = BTreeMap::new();
    for n in 1..=4u64 {
        gw.insert(
            n,
            (
                var(&format!("SPRIG_LIVE_GW{n}_MYSQL")),
                var(&format!("SPRIG_LIVE_GW{n}_KAFKA")),
            ),
        );
    }
    Env {
        global,
        dc,
        tenant: var("SPRIG_LIVE_TENANT"),
        user: var("SPRIG_LIVE_USER"),
        password: var("SPRIG_LIVE_PASSWORD"),
        gw,
    }
}

impl Env {
    async fn tenant_id(&self) -> u64 {
        let prefix = self.global.tier().key("tenants/").unwrap();
        let page = self
            .global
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
            if let Ok(r) =
                sprig_meta::Record::<sprig_gateway::inherited::DirEntry>::decode(&kv.value)
                && r.body.name == self.tenant
            {
                return r.body.tenant_id;
            }
        }
        panic!("no tenant {} in the directory", self.tenant);
    }

    fn opts(&self, n: u64) -> OptsBuilder {
        let (host, port) = self.gw[&n].0.rsplit_once(':').unwrap();
        OptsBuilder::default()
            .ip_or_hostname(host)
            .tcp_port(port.parse().unwrap())
            .user(Some(&self.user))
            .pass(Some(&self.password))
            .ssl_opts(Some(
                SslOpts::default().with_danger_accept_invalid_certs(true),
            ))
    }

    /// Runs `q` through gateway `n`, retrying while the cluster settles.
    async fn sql(&self, n: u64, q: &str) {
        let t0 = Instant::now();
        loop {
            let r = match Conn::new(self.opts(n)).await {
                Ok(mut c) => c.query_drop(q).await,
                Err(e) => Err(e),
            };
            match r {
                Ok(()) => return,
                Err(e) => {
                    assert!(t0.elapsed() < Duration::from_secs(60), "{q}: {e}");
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    }

    /// The node whose Kafka listener is at `host:port` (Metadata's broker).
    fn node_at(&self, addr: &str) -> Option<u64> {
        let port = addr.rsplit_once(':')?.1;
        self.gw
            .iter()
            .find(|(_, (_, k))| k.rsplit_once(':').is_some_and(|(_, p)| p == port))
            .map(|(n, _)| *n)
    }
}

type Kc = Client<TcpStream>;

/// A Kafka connection logged in as the live user (SCRAM-SHA-256, else
/// PLAIN: the stack's Kafka listener has TLS off).
async fn kafka(env: &Env, addr: &str) -> Option<Kc> {
    let s = TcpStream::connect(addr).await.ok()?;
    let mut c = Client::new(s, "se1652");
    if c.sasl_scram(
        sprig_proto_kafka::sasl::ScramMechanism::Sha256,
        &env.user,
        &env.password,
    )
    .await
    .is_ok()
    {
        return Some(c);
    }
    let s = TcpStream::connect(addr).await.ok()?;
    let mut c = Client::new(s, "se1652");
    c.sasl_plain(&env.user, &env.password).await.ok()?;
    Some(c)
}

/// Each partition's leader as a node id, from gateway `via`'s Metadata
/// (partitions without a leader yet are left out).
async fn leaders(env: &Env, via: u64, topic: &str) -> BTreeMap<i32, u64> {
    let req = MetadataRequest {
        topics: Some(vec![metadata_request::MetadataRequestTopic {
            name: Some(topic.into()),
            ..Default::default()
        }]),
        ..Default::default()
    };
    let Some(mut c) = kafka(env, &env.gw[&via].1).await else {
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
        if let Some(n) = brokers.get(&p.leader_id).and_then(|a| env.node_at(a)) {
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

/// Produces one batch to `part`'s leader (asking Metadata again on a
/// retryable answer); the error codes seen on the way.
async fn produce(env: &Env, topic: &str, part: i32, records: &[u8]) -> Vec<i16> {
    let t0 = Instant::now();
    let mut seen = Vec::new();
    loop {
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "partition {part}: no acknowledgement; errors {seen:?}"
        );
        let via = 1 + (seen.len() as u64 % 4);
        let leader = leaders(env, via, topic).await.get(&part).copied();
        let answer = match leader {
            None => None,
            Some(n) => match kafka(env, &env.gw[&n].1).await {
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
        match answer {
            Some(r) => {
                let p = &r.responses[0].partition_responses[0];
                if p.error_code == err::NONE {
                    return seen;
                }
                seen.push(p.error_code);
            }
            None => seen.push(-2),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every record value of `part`, read from gateway `n`.
async fn fetch_all(env: &Env, n: u64, topic: &str, part: i32) -> Vec<String> {
    let mut c = kafka(env, &env.gw[&n].1).await.unwrap();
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

/// Waits until `f` holds for the unit's own descriptor (`None`: it has none).
async fn wait_desc(
    env: &Env,
    tenant: u64,
    unit: u64,
    what: &str,
    f: impl Fn(Option<&UnitDescriptor>) -> bool,
) -> Option<UnitDescriptor> {
    let t0 = Instant::now();
    loop {
        let d = units::read_unit(env.dc.as_ref(), tenant, unit)
            .await
            .unwrap();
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

fn sorted(v: &[u64]) -> Vec<u64> {
    let mut v = v.to_vec();
    v.sort_unstable();
    v
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: tools/live/stack.sh up 4 with placement on, SPRIGDB_ENGINE_STREAM_GROUPS=4 and SPRIGDB_ENGINE_STREAM_GROUP_PLACEMENT=own"]
async fn partition_groups_are_placed_moved_and_led_on_their_own() {
    let env = env().await;
    let tenant = env.tenant_id().await;
    let td = units::read(env.dc.as_ref(), tenant)
        .await
        .unwrap()
        .expect("the tenant has a descriptor (placement on)");
    let tv = sorted(&td.voters);
    assert_eq!(tv.len(), 3, "the tenant's voters: {td:?}");
    let spare = (1..=4u64).find(|n| !tv.contains(n)).unwrap();
    println!(
        "tenant {tenant}: voters {tv:?}, home {}, spare node {spare}",
        td.home
    );

    // 1. A stream of 8 partitions, written over Kafka: groups 0..3 start.
    let topic = format!("{DB}.ev");
    env.sql(1, &format!("DROP DATABASE IF EXISTS {DB}")).await;
    env.sql(1, &format!("CREATE DATABASE {DB}")).await;
    env.sql(1, &format!("CREATE STREAM {topic} PARTITIONS {PARTS}"))
        .await;
    let t0 = Instant::now();
    for p in 0..PARTS {
        let seen = produce(&env, &topic, p, &batch("a", p, PER)).await;
        println!("partition {p}: batch a acknowledged (retried on {seen:?})");
    }
    println!(
        "batch a: {} records in {:.1} s",
        PARTS as usize * PER,
        t0.elapsed().as_secs_f64()
    );

    // 2. Each group gets a descriptor of its own: the tenant's voters, led
    //    where the partition-group rule led it (no leadership change).
    let group = |g: u32| sprig_streams::seg::group_unit(tenant, g);
    let mut own = BTreeMap::new();
    for g in 0..GROUPS {
        let d = wait_desc(&env, tenant, group(g), "a descriptor of its own", |d| {
            d.is_some()
        })
        .await
        .unwrap();
        assert_eq!(
            sorted(&d.voters),
            tv,
            "group {g} starts on the tenant's voters"
        );
        assert_eq!(d.tenant, tenant);
        let want = tv[((tenant % 3 + u64::from(g)) % 3) as usize];
        assert_eq!(d.home, want, "group {g} is homed where it was led");
        assert!(d.moving.is_none());
        println!(
            "group {g} (unit {}): own descriptor, voters {:?}, home {}",
            group(g),
            d.voters,
            d.home
        );
        own.insert(g, d);
    }
    // Metadata names each partition's group home as its leader.
    let t1 = Instant::now();
    loop {
        let l = leaders(&env, td.home, &topic).await;
        let ok = (0..PARTS).all(|p| l.get(&p) == Some(&own[&((p as u32) % GROUPS)].home));
        if ok {
            println!("Metadata: leaders {l:?}");
            break;
        }
        assert!(
            t1.elapsed() < Duration::from_secs(60),
            "leaders {l:?} vs homes {own:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // 3. Group 0's replica moves to the spare node (a move of that group
    //    alone), then the spare becomes its home.
    let g0 = &own[&0];
    let from = g0.voters.iter().copied().find(|v| *v != g0.home).unwrap();
    let t2 = Instant::now();
    units::start_move_unit(
        env.dc.as_ref(),
        tenant,
        group(0),
        from,
        spare,
        "test: SE1652",
    )
    .await
    .unwrap();
    let moved = wait_desc(&env, tenant, group(0), "the move to finish", |d| {
        d.is_some_and(|d| d.moving.is_none() && d.voters.contains(&spare))
    })
    .await
    .unwrap();
    println!(
        "group 0 moved {from} -> {spare} in {:.1} s: voters {:?}",
        t2.elapsed().as_secs_f64(),
        moved.voters
    );
    assert!(!moved.voters.contains(&from));
    units::set_home_unit(env.dc.as_ref(), tenant, group(0), spare)
        .await
        .unwrap();

    // 3a. The spare node holds no copy of the tenant's unit, so it can't
    //     load the tenant's catalog for a produce: group 0 is led by one of
    //     its voters that holds the tenant, and writes go on.
    let t3 = Instant::now();
    let led = agreed(&env, &topic, "led by a voter holding the tenant", |p, n| {
        if (p as u32).is_multiple_of(GROUPS) {
            n != spare && moved.voters.contains(&n) && tv.contains(&n)
        } else {
            n != spare
        }
    })
    .await;
    println!(
        "group 0 homed on node {spare} (no tenant copy there): led by a tenant voter after {:.1} s; \
         Metadata: {led:?}",
        t3.elapsed().as_secs_f64()
    );
    for p in 0..PARTS {
        let seen = produce(&env, &topic, p, &batch("b", p, PER)).await;
        if !seen.is_empty() {
            println!("partition {p}: batch b retried on {seen:?}");
        }
    }

    // 3b. One of the tenant's own voters moves to the spare node (node
    //     `from`, which group 0 left): group 0 is led there now, and group
    //     1, homed on `from`, moves its leadership to a voter of the tenant.
    let t4 = Instant::now();
    units::start_move(env.dc.as_ref(), tenant, from, spare, "test: SE1652")
        .await
        .unwrap();
    let td2 = wait_desc(&env, tenant, tenant, "the tenant's move to finish", |d| {
        d.is_some_and(|d| d.moving.is_none() && d.voters.contains(&spare))
    })
    .await
    .unwrap();
    let tv2 = sorted(&td2.voters);
    println!(
        "the tenant's unit moved {from} -> {spare} in {:.1} s: voters {tv2:?}",
        t4.elapsed().as_secs_f64()
    );
    let t5 = Instant::now();
    let led = agreed(
        &env,
        &topic,
        "group 0 on the spare node, all on tenant voters",
        |p, n| (p as u32).is_multiple_of(GROUPS) == (n == spare) && tv2.contains(&n),
    )
    .await;
    println!(
        "group 0 led on node {spare} after {:.1} s; every gateway's Metadata: {led:?}",
        t5.elapsed().as_secs_f64()
    );
    for g in 1..GROUPS {
        let d = units::read_unit(env.dc.as_ref(), tenant, group(g))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            sorted(&d.voters),
            tv,
            "group {g} didn't move with the tenant"
        );
    }

    // 4. New records land on every partition, the moved group's included,
    //    and every record reads back once, in order, from each leader.
    for p in 0..PARTS {
        let seen = produce(&env, &topic, p, &batch("c", p, PER)).await;
        if !seen.is_empty() {
            println!("partition {p}: batch c retried on {seen:?}");
        }
    }
    let l = leaders(&env, td2.home, &topic).await;
    for p in 0..PARTS {
        let n = l[&p];
        let got = fetch_all(&env, n, &topic, p).await;
        let want: Vec<String> = ["a", "b", "c"]
            .iter()
            .flat_map(|t| (0..PER).map(move |i| format!("{t}-{p}-{i}")))
            .collect();
        assert_eq!(got, want, "partition {p} read from gw{n}");
    }
    println!(
        "every partition holds its {} records once, in order (group 0's led on node {spare})",
        3 * PER
    );
}

/// Waits (120 s) until every gateway's Metadata names a leader for every
/// partition and `ok(partition, leader)` holds for each; the last answer.
async fn agreed(
    env: &Env,
    topic: &str,
    what: &str,
    ok: impl Fn(i32, u64) -> bool,
) -> BTreeMap<i32, u64> {
    let t0 = Instant::now();
    loop {
        // Every gateway that answers (a gateway with no copy of the tenant
        // may not), at least three.
        let mut agree = true;
        let mut answered = 0;
        let mut last = BTreeMap::new();
        for via in 1..=4u64 {
            let l = leaders(env, via, topic).await;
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
