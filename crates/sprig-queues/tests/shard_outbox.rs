//! Dead letters of queues split into shard units (SE1657), in process on
//! one engine: a rejected message of a queue placed in a shard reaches its
//! dead-letter queue through that shard's own outbox part, forwarded by
//! the part's forwarder, and the tenant's unit takes no write for it (with
//! spread leaders the owner's node doesn't lead it, so a write there
//! failed the owner's batch and the dead letter never arrived).

#![allow(clippy::unwrap_used, clippy::too_many_lines, missing_docs)]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use lapin::options::{
    BasicAckOptions, BasicGetOptions, BasicPublishOptions, BasicRejectOptions,
    ConfirmSelectOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable, ShortString};
use lapin::{BasicProperties, Channel};
use sprig_engine::{Durability, Engine, EngineConfig, UnitId};
use sprig_queues::enginestore::{EngineQueues, queue_unit};
use sprig_queues::mem::MemLeases;
use sprig_queues::store::MsgStore;

const TENANT: u64 = 42;

fn engine(tag: &str) -> (Engine, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "sprig-queues-shard-outbox-{tag}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = EngineConfig::new(&dir);
    cfg.log.sync = sprig_engine::log::SyncMode::Off;
    cfg.checkpoint_interval = Duration::ZERO;
    cfg.budget.engine_mb = 64;
    (Engine::open(cfg).unwrap(), dir)
}

/// Splits the tenant's (still empty) queues object into shards 2 and 3 by
/// queue slot, as the split route's job runner does on one node.
fn split_queues(e: &Engine) {
    use sprig_engine::shards::{Placement, SplitCmd, SplitSpec, Target, rules};
    let unit = UnitId(TENANT);
    let job = 93;
    let object = sprig_engine::keys::QUEUES_OBJECT;
    let spec = SplitSpec {
        job,
        tenant: TENANT,
        sources: vec![0],
        objects: vec![object],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: rules::queue_slot_hash(512),
                shard: 3,
            },
        ],
        dist: vec![(object, Placement::QueueName)],
    };
    e.propose_split(unit, &SplitCmd::Build(spec), Durability::Local)
        .unwrap()
        .wait_applied()
        .unwrap();
    let mut after = Vec::new();
    while let Some((from, to)) = e.next_split_chunk(unit, &after, 4096).unwrap() {
        let cmd = SplitCmd::Chunk {
            job,
            from,
            to: to.clone(),
        };
        e.propose_split(unit, &cmd, Durability::Local)
            .unwrap()
            .wait_applied()
            .unwrap();
        after = to;
    }
    e.propose_cutover(unit, job, vec![1], 0, Durability::Local)
        .unwrap()
        .wait_applied()
        .unwrap();
    assert!(e.object_map(TENANT, object).is_some());
}

async fn declare(ch: &Channel, q: &str, a: FieldTable) {
    ch.queue_declare(
        q.into(),
        QueueDeclareOptions {
            durable: true,
            ..QueueDeclareOptions::default()
        },
        a,
    )
    .await
    .unwrap();
}

/// Publishes `body` to queue `q` until it is confirmed (the shard units
/// may still be being born).
async fn publish(ch: &Channel, q: &str, body: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let ack = ch
            .basic_publish(
                "".into(),
                q.into(),
                BasicPublishOptions::default(),
                body.as_bytes(),
                BasicProperties::default().with_delivery_mode(2),
            )
            .await
            .unwrap()
            .await
            .unwrap()
            .is_ack();
        if ack {
            return;
        }
        assert!(Instant::now() < deadline, "publish never confirmed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn get_within(ch: &Channel, q: &str, secs: u64) -> Option<lapin::message::BasicGetMessage> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let m = ch
            .basic_get(q.into(), BasicGetOptions::default())
            .await
            .unwrap();
        if m.is_some() || Instant::now() >= deadline {
            return m;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_queues_dead_letter_goes_through_its_own_outbox_part() {
    let (e, dir) = engine("dl");
    split_queues(&e);
    let queues = Arc::new(EngineQueues::new(e.clone(), Durability::Local));
    let catalog = common::mem_catalog();
    let q2 = Arc::clone(&queues);
    let opened: Arc<std::sync::Mutex<Vec<(u64, u32)>>> = Arc::default();
    let o2 = Arc::clone(&opened);
    catalog.set_store_factory(Arc::new(move |t, d| {
        o2.lock().unwrap().push((t, d));
        q2.store(t, d) as Arc<dyn MsgStore>
    }));
    let leases = MemLeases::new();
    let srv = common::server_on(
        Arc::clone(&catalog),
        Arc::new(leases.for_gateway("gw-a")),
        1,
    )
    .await;
    let conn = common::lapin(&srv).await;
    let ch = conn.create_channel().await.unwrap();
    ch.confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    let src = common::uniq("src");
    let dlq = common::uniq("dlq");
    declare(&ch, &dlq, FieldTable::default()).await;
    let mut a = FieldTable::default();
    a.insert(
        ShortString::from("x-dead-letter-exchange"),
        AMQPValue::LongString("".into()),
    );
    a.insert(
        ShortString::from("x-dead-letter-routing-key"),
        AMQPValue::LongString(dlq.as_str().into()),
    );
    declare(&ch, &src, a).await;
    publish(&ch, &src, "poison").await;
    let m = get_within(&ch, &src, 10).await.expect("delivered");
    // From here the dead letter's way must not write the tenant's unit.
    let home = e.consensus().applied_index(UnitId(TENANT));
    m.reject(BasicRejectOptions { requeue: false })
        .await
        .unwrap();
    let dead = get_within(&ch, &dlq, 20).await.expect("dead-lettered");
    assert_eq!(&*dead.data, b"poison");
    dead.ack(BasicAckOptions::default()).await.unwrap();
    // Every queue is in a shard unit; the dead letter's row is gone from
    // every part once forwarded.
    let vhosts = opened.lock().unwrap().clone();
    assert!(!vhosts.is_empty());
    for &(t, d) in &vhosts {
        assert_eq!(t, TENANT);
        for q in 1..=64 {
            assert_ne!(
                queue_unit(&e, t, q),
                UnitId(TENANT),
                "db {d} queue {q} home"
            );
        }
        assert_eq!(queues.store(t, d).outbox_parts(), vec![0, 2, 3]);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut left = usize::MAX;
    while Instant::now() < deadline {
        left = 0;
        for &(t, d) in &vhosts {
            let s = queues.store(t, d);
            for p in s.outbox_parts() {
                left += s.outbox_part(p, 100).await.unwrap().len();
            }
        }
        if left == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(left, 0, "outbox rows left");
    assert_eq!(
        e.consensus().applied_index(UnitId(TENANT)),
        home,
        "the dead letter wrote the tenant's unit"
    );
    drop(conn);
    let _ = std::fs::remove_dir_all(dir);
}
