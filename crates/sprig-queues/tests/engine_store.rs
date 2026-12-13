//! The engine-backed message store against the in-memory one: the same
//! rules (fence, `uk_msg`, ordering, outbox, delays, ledger), a random
//! model comparison, and recovery after a restart.

#![allow(
    clippy::unwrap_used,
    clippy::many_single_char_names,
    clippy::too_many_lines,
    missing_docs
)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use proptest::prelude::*;
use sprig_engine::log::SyncMode;
use sprig_engine::{Durability, Engine, EngineConfig, StoreKind};
use sprig_queues::enginestore::EngineQueues;
use sprig_queues::memstore::MemStore;
use sprig_queues::store::{
    DelayedRow, LaneState, MsgId, MsgRef, MsgStore, OutDest, OutKind, OutboxRow, StoreError,
    StoredMsg, WriteBatch,
};

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-queues-store-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        Self(p)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn engine(dir: &Path) -> Engine {
    let mut c = EngineConfig::new(dir);
    c.store = StoreKind::Rocks;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 64;
    Engine::open(c).unwrap()
}

fn id(n: u64) -> MsgId {
    let mut a = [0u8; 16];
    a[..8].copy_from_slice(&n.to_be_bytes());
    a[6] = 0x70 | (a[6] & 0x0F);
    a
}

fn msg(lane: u16, pclass: u8, seq: u64, n: u64) -> StoredMsg {
    StoredMsg {
        lane,
        pclass,
        seq,
        msg_id: id(n),
        fmt: 0,
        exchange: "ex".into(),
        routing_key: format!("rk{n}"),
        props: Bytes::from_static(b"props"),
        body: Bytes::from(vec![
            u8::try_from(n % 251).unwrap();
            10 + usize::try_from(n % 50).unwrap()
        ]),
        expires_at_ms: n.is_multiple_of(3).then_some(i64::try_from(n).unwrap()),
        delivery_count: 0,
        deaths: n.is_multiple_of(5).then(|| Bytes::from_static(b"death")),
    }
}

fn r(m: &StoredMsg) -> MsgRef {
    MsgRef {
        lane: m.lane,
        pclass: m.pclass,
        seq: m.seq,
        msg_id: m.msg_id,
    }
}

fn out(n: u64, kind: OutKind) -> OutboxRow {
    OutboxRow {
        out_id: id(1_000_000 + n),
        kind,
        dest: OutDest::Queues(vec![7, 8]),
        msg_id: id(n),
        fmt: 1,
        exchange: "dlx".into(),
        routing_key: "k".into(),
        props: Bytes::from_static(b"p"),
        body: Bytes::from_static(b"b"),
        deaths: Some(Bytes::from_static(b"x-death")),
    }
}

async fn both_rules(s: &dyn MsgStore) {
    let c = s.claim(7, 0).await.unwrap();
    assert_eq!((c.epoch, c.state.next_seq, c.count), (1, 1, 0));
    let ms: Vec<StoredMsg> = (1..=10)
        .map(|n| msg(0, u8::from(n % 2 == 0), n, n))
        .collect();
    let state = LaneState {
        next_seq: 11,
        delivered_hwm: 0,
        ready_count: 10,
        ready_bytes: 100,
    };
    s.write(&WriteBatch {
        queue: 7,
        lane: 0,
        epoch: 1,
        inserts: ms.clone(),
        forwarded: vec![id(500)],
        state,
        ..WriteBatch::default()
    })
    .await
    .unwrap();
    // Priority class first, then sequence.
    let all = s.load(7, 0, None, 100).await.unwrap();
    let order: Vec<u64> = all.iter().map(|m| m.seq).collect();
    assert_eq!(order, vec![1, 3, 5, 7, 9, 2, 4, 6, 8, 10]);
    assert_eq!(all[0], ms[0]);
    let after = s.load(7, 0, Some((0, 5)), 2).await.unwrap();
    assert_eq!(after.iter().map(|m| m.seq).collect::<Vec<_>>(), vec![7, 9]);
    assert_eq!(
        s.existing(7, &[id(3), id(99), id(500)]).await.unwrap(),
        vec![id(3), id(500)]
    );
    // uk_msg: a duplicate fails the whole batch.
    let dup = s
        .write(&WriteBatch {
            queue: 7,
            lane: 0,
            epoch: 1,
            inserts: vec![msg(0, 0, 11, 3)],
            state,
            ..WriteBatch::default()
        })
        .await;
    assert!(matches!(dup, Err(StoreError::Failed(_))));
    // Acks (a contiguous run and singles), a requeue count, a dead letter.
    s.write(&WriteBatch {
        queue: 7,
        lane: 0,
        epoch: 1,
        deletes: vec![r(&ms[0]), r(&ms[2]), r(&ms[4]), r(&ms[1])],
        counts: vec![(r(&ms[5]), 3)],
        outbox: vec![out(1, OutKind::DeadLetter)],
        state,
        ..WriteBatch::default()
    })
    .await
    .unwrap();
    let left = s.load(7, 0, None, 100).await.unwrap();
    assert_eq!(
        left.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![7, 9, 4, 6, 8, 10]
    );
    assert_eq!(left.iter().find(|m| m.seq == 6).unwrap().delivery_count, 3);
    assert_eq!(s.stored(7).await.unwrap(), 6);
    // A delete whose id doesn't match does nothing.
    s.write(&WriteBatch {
        queue: 7,
        lane: 0,
        epoch: 1,
        deletes: vec![MsgRef {
            msg_id: id(4242),
            ..r(&ms[6])
        }],
        state,
        ..WriteBatch::default()
    })
    .await
    .unwrap();
    assert_eq!(s.stored(7).await.unwrap(), 6);
    // A takeover fences the old owner.
    let c2 = s.claim(7, 0).await.unwrap();
    assert_eq!((c2.epoch, c2.count, c2.state), (2, 6, state));
    let fenced = s
        .write(&WriteBatch {
            queue: 7,
            lane: 0,
            epoch: 1,
            state,
            ..WriteBatch::default()
        })
        .await;
    assert_eq!(fenced, Err(StoreError::Fenced));
    assert_eq!(s.purge(7, 0, 1, &[]).await, Err(StoreError::Fenced));
    assert_eq!(s.purge(7, 0, 2, &[9, 10]).await.unwrap(), 4);
    assert_eq!(
        s.load(7, 0, None, 100)
            .await
            .unwrap()
            .iter()
            .map(|m| m.seq)
            .collect::<Vec<_>>(),
        vec![9, 10]
    );
    // Outbox.
    let ob = s.outbox(10).await.unwrap();
    assert_eq!(ob, vec![out(1, OutKind::DeadLetter)]);
    assert_eq!(s.outbox_rows(&[id(1_000_001)]).await.unwrap().len(), 1);
    s.outbox_done(&[id(1_000_001)]).await.unwrap();
    assert!(s.outbox(10).await.unwrap().is_empty());
    // Delays.
    for (due, n) in [(300, 1u64), (100, 2), (200, 3)] {
        s.delay(&DelayedRow {
            exchange_id: 9,
            exchange: "dx".into(),
            due_ms: due,
            msg_id: id(n),
            routing_key: "rk".into(),
            fmt: 0,
            props: Bytes::from_static(b"p"),
            body: Bytes::from_static(b"b"),
        })
        .await
        .unwrap();
    }
    assert_eq!(s.next_due().await.unwrap(), Some(100));
    assert_eq!(s.release_due(250, 10).await.unwrap(), 2);
    assert_eq!(s.next_due().await.unwrap(), Some(300));
    let due = s.outbox(10).await.unwrap();
    assert_eq!(due.len(), 2);
    assert!(due.iter().all(|o| o.kind == OutKind::Delayed));
    let mut ids: Vec<MsgId> = due.iter().map(|o| o.msg_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![id(2), id(3)]);
    // Ledger purge.
    assert_eq!(s.purge_ledger(i64::MAX, i64::MAX).await.unwrap(), 1);
    assert!(s.existing(7, &[id(500)]).await.unwrap().is_empty());
    s.drop_queue(7).await.unwrap();
    assert_eq!(s.stored(7).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_store_keeps_the_memory_stores_rules() {
    both_rules(&MemStore::new()).await;
    let d = Dir::new("rules");
    let q = EngineQueues::new(engine(&d.0), Durability::Local);
    both_rules(q.store(42, 1).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_lanes_and_outbox_survive_a_restart() {
    let d = Dir::new("restart");
    let before;
    {
        let q = EngineQueues::new(engine(&d.0), Durability::Local);
        let s = q.store(42, 1);
        s.claim(3, 1).await.unwrap();
        s.write(&WriteBatch {
            queue: 3,
            lane: 1,
            epoch: 1,
            inserts: (1..=500).map(|n| msg(1, 0, n, n)).collect(),
            outbox: vec![out(9, OutKind::Publish)],
            state: LaneState {
                next_seq: 501,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
        let acks: Vec<MsgRef> = (1..=200).map(|n| r(&msg(1, 0, n, n))).collect();
        s.write(&WriteBatch {
            queue: 3,
            lane: 1,
            epoch: 1,
            deletes: acks,
            state: LaneState {
                next_seq: 501,
                delivered_hwm: 200,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
        before = s.load(3, 1, None, 10_000).await.unwrap();
        assert_eq!(before.len(), 300);
    }
    let q = EngineQueues::new(engine(&d.0), Durability::Local);
    let s = q.store(42, 1);
    assert_eq!(s.load(3, 1, None, 10_000).await.unwrap(), before);
    let c = s.claim(3, 1).await.unwrap();
    assert_eq!((c.epoch, c.count, c.state.delivered_hwm), (2, 300, 200));
    assert_eq!(s.outbox(10).await.unwrap().len(), 1);
    // Another vhost of the same tenant sees nothing of it.
    let other = q.store(42, 2);
    assert!(other.load(3, 1, None, 10).await.unwrap().is_empty());
    assert!(other.outbox(10).await.unwrap().is_empty());
}

#[derive(Debug, Clone)]
enum Step {
    Publish(u8, u8),
    Ack(Vec<usize>),
    Count(usize, u32),
    Claim,
    Purge(Vec<usize>),
    StaleWrite,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (1u8..6, 0u8..3).prop_map(|(n, p)| Step::Publish(n, p)),
        3 => proptest::collection::vec(0usize..64, 0..8).prop_map(Step::Ack),
        1 => (0usize..64, 0u32..9).prop_map(|(i, n)| Step::Count(i, n)),
        1 => Just(Step::Claim),
        1 => proptest::collection::vec(0usize..64, 0..4).prop_map(Step::Purge),
        1 => Just(Step::StaleWrite),
    ]
}

async fn run_model(steps: Vec<Step>, e: &EngineQueues, scope: u32) {
    let mem = MemStore::new();
    let eng = e.store(1, scope);
    let stores: [&dyn MsgStore; 2] = [&mem, eng.as_ref()];
    let mut epoch = 0;
    for s in &stores {
        epoch = s.claim(1, 0).await.unwrap().epoch;
    }
    let mut next = 1u64;
    let mut n = 0u64;
    for st in steps {
        let live = mem.load(1, 0, None, 10_000).await.unwrap();
        let pick = |i: &usize| live.get(i % live.len().max(1)).cloned();
        let state = LaneState {
            next_seq: next,
            ..LaneState::default()
        };
        let mut b = WriteBatch {
            queue: 1,
            lane: 0,
            epoch,
            state,
            ..WriteBatch::default()
        };
        match st {
            Step::Publish(k, p) => {
                for _ in 0..k {
                    n += 1;
                    b.inserts.push(msg(0, p, next, n));
                    next += 1;
                }
                b.state.next_seq = next;
            }
            Step::Ack(is) => b.deletes = is.iter().filter_map(pick).map(|m| r(&m)).collect(),
            Step::Count(i, c) => b.counts = pick(&i).map(|m| (r(&m), c)).into_iter().collect(),
            Step::Claim => {
                let mut got = Vec::new();
                for s in &stores {
                    let c = s.claim(1, 0).await.unwrap();
                    got.push((c.epoch, c.count, c.bytes));
                }
                assert_eq!(got[0], got[1]);
                epoch = got[0].0;
                continue;
            }
            Step::Purge(keep) => {
                let keep: Vec<u64> = keep.iter().filter_map(pick).map(|m| m.seq).collect();
                let a = mem.purge(1, 0, epoch, &keep).await;
                let z = eng.purge(1, 0, epoch, &keep).await;
                assert_eq!(a, z);
                continue;
            }
            Step::StaleWrite => b.epoch = epoch.saturating_sub(1),
        }
        let a = mem.write(&b).await;
        let z = eng.write(&b).await;
        assert_eq!(a, z, "{b:?}");
        let x = mem.load(1, 0, None, 10_000).await.unwrap();
        let y = eng.load(1, 0, None, 10_000).await.unwrap();
        assert_eq!(x, y);
        assert_eq!(mem.stored(1).await.unwrap(), eng.stored(1).await.unwrap());
    }
}

#[test]
fn random_owner_batches_match_the_memory_store() {
    let d = Dir::new("model");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let e = Arc::new(EngineQueues::new(engine(&d.0), Durability::Local));
    let scope = std::sync::atomic::AtomicU32::new(0);
    let cases = std::env::var("SPRIG_MODEL_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);
    proptest!(ProptestConfig::with_cases(cases), |(steps in proptest::collection::vec(step(), 1..60))| {
        let s = scope.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        rt.block_on(run_model(steps, &e, s));
    });
}

/// A requeued message (its delivery count raised) that is acknowledged
/// before the owner's batch is written: the count and the delete are in
/// one batch, and the message stays deleted, after a restart too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_and_a_delete_of_one_message_in_one_batch_delete_it() {
    let d = Dir::new("count-delete");
    {
        let q = EngineQueues::new(engine(&d.0), Durability::Local);
        let s = q.store(42, 1);
        let c = s.claim(5, 0).await.unwrap();
        let m = msg(0, 0, 1, 1);
        s.write(&WriteBatch {
            queue: 5,
            lane: 0,
            epoch: c.epoch,
            inserts: vec![m.clone()],
            state: LaneState {
                next_seq: 2,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
        s.write(&WriteBatch {
            queue: 5,
            lane: 0,
            epoch: c.epoch,
            counts: vec![(r(&m), 1)],
            deletes: vec![r(&m)],
            state: LaneState {
                next_seq: 2,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
        assert!(s.load(5, 0, None, 10).await.unwrap().is_empty());
        assert!(s.existing(5, &[m.msg_id]).await.unwrap().is_empty());
    }
    let q = EngineQueues::new(engine(&d.0), Durability::Local);
    let s = q.store(42, 1);
    s.claim(5, 0).await.unwrap();
    assert!(s.load(5, 0, None, 10).await.unwrap().is_empty());
}

/// A claim while the old owner's write is in flight starts from that
/// write's lane state (no sequence number is given twice), and the old
/// owner's next write is fenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_starts_from_the_newest_written_state_and_fences() {
    let d = Dir::new("claim-newest");
    let q = EngineQueues::new(engine(&d.0), Durability::Local);
    let s = q.store(42, 1);
    let c1 = s.claim(6, 0).await.unwrap();
    s.write(&WriteBatch {
        queue: 6,
        lane: 0,
        epoch: c1.epoch,
        inserts: (1..=10).map(|n| msg(0, 0, n, n)).collect(),
        state: LaneState {
            next_seq: 11,
            ..LaneState::default()
        },
        ..WriteBatch::default()
    })
    .await
    .unwrap();
    let c2 = s.claim(6, 0).await.unwrap();
    assert_eq!(c2.epoch, c1.epoch + 1);
    assert_eq!(c2.state.next_seq, 11);
    assert_eq!(c2.count, 10);
    let stale = s
        .write(&WriteBatch {
            queue: 6,
            lane: 0,
            epoch: c1.epoch,
            inserts: vec![msg(0, 0, 11, 11)],
            state: LaneState {
                next_seq: 12,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await;
    assert_eq!(stale, Err(StoreError::Fenced));
}

/// The forward ledger: a purge past the general cutoff takes only the rows
/// of other ids; change ids (UUID version 8) stay until their own cutoff,
/// in both stores.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn change_ids_outlive_other_ledger_rows_in_both_stores() {
    let d = Dir::new("ledger");
    let q = EngineQueues::new(engine(&d.0), Durability::Local);
    let eng = q.store(42, 1);
    let mem = MemStore::new();
    let id = |change: bool, i: u8| -> MsgId {
        let mut b = [i; 16];
        b[6] = if change { 0x80 } else { 0x70 } | (i & 0x0f);
        b
    };
    for s in [&mem as &dyn MsgStore, eng.as_ref()] {
        let c = s.claim(8, 0).await.unwrap();
        s.write(&WriteBatch {
            queue: 8,
            lane: 0,
            epoch: c.epoch,
            forwarded: (0..6u8).map(|i| id(i % 2 == 0, i)).collect(),
            state: LaneState {
                next_seq: 1,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
        let all: Vec<MsgId> = (0..6u8).map(|i| id(i % 2 == 0, i)).collect();
        assert_eq!(s.existing(8, &all).await.unwrap().len(), 6);
        assert_eq!(s.purge_ledger(i64::MAX, 0).await.unwrap(), 3);
        let left = s.existing(8, &all).await.unwrap();
        assert_eq!(left.len(), 3);
        assert!(left.iter().all(sprig_queues::store::is_change_id));
        assert_eq!(s.purge_ledger(i64::MAX, i64::MAX).await.unwrap(), 3);
    }
}

/// The newest lane states are a cache of what the tenant's log wrote: when
/// this node takes the tenant's unit again, the cache is rebuilt from the
/// store, so an owner fenced meanwhile (here by a second store instance
/// standing in for another leader) is refused.
#[tokio::test]
async fn the_lane_cache_rebuilds_when_the_unit_is_led_again() {
    let d = Dir::new("lead");
    let e = engine(&d.0);
    let a = EngineQueues::new(e.clone(), Durability::Local).store(42, 1);
    let b = EngineQueues::new(e.clone(), Durability::Local).store(42, 1);
    assert_eq!(a.claim(5, 0).await.unwrap().epoch, 1);
    // Elsewhere, a new owner claims the lane (epoch 2) through the log.
    assert_eq!(b.claim(5, 0).await.unwrap().epoch, 2);
    let w = WriteBatch {
        queue: 5,
        lane: 0,
        epoch: 1,
        ..WriteBatch::default()
    };
    // The old owner's cache still says epoch 1 (a write now would pass the
    // fence and put epoch 1 back); this node takes the tenant's unit again,
    // and the cache is rebuilt from the stored state.
    e.lead(Engine::unit_of_tenant(42));
    assert!(matches!(a.write(&w).await, Err(StoreError::Fenced)));
    a.write(&WriteBatch { epoch: 2, ..w }).await.unwrap();
}

/// Splits tenant `tenant`'s queues out of its unit into shards 2 and 3 by
/// queue slot (SE1653), as the split route's job runner does on one node.
fn split_queues(e: &Engine, tenant: u64) {
    use sprig_engine::shards::{Placement, SplitCmd, SplitSpec, Target, rules};
    let unit = sprig_engine::UnitId(tenant);
    let job = 91;
    let object = sprig_engine::keys::QUEUES_OBJECT;
    let spec = SplitSpec {
        job,
        tenant,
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
    assert!(e.object_map(tenant, object).is_some());
}

/// The queues split by queue slot (SE1653): each queue's messages, lane
/// state and ledger move to its slot's shard unit and the store keeps
/// serving them there (load, claim, write, dead letters, drop); the
/// vhost's outbox stays in the tenant's unit, and a moved queue's dead
/// letters are its shard's own outbox part, written without touching the
/// tenant's unit (SE1657: with spread leaders the owner doesn't lead it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queues_split_by_queue_slot_and_keep_their_messages() {
    use sprig_engine::shards::{rules, shard_unit};
    use sprig_queues::enginestore::queue_unit;
    let d = Dir::new("split");
    let e = engine(&d.0);
    let q = EngineQueues::new(e.clone(), Durability::Local);
    let s = q.store(42, 1);
    let queues: Vec<u64> = (1..=16).collect();
    let five =
        |qid: u64| -> Vec<StoredMsg> { (1..=5).map(|n| msg(0, 0, n, qid * 100 + n)).collect() };
    for &qid in &queues {
        s.claim(qid, 0).await.unwrap();
        s.write(&WriteBatch {
            queue: qid,
            lane: 0,
            epoch: 1,
            inserts: five(qid),
            forwarded: vec![id(qid * 100 + 1)],
            state: LaneState {
                next_seq: 6,
                ready_count: 5,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
        assert_eq!(queue_unit(&e, 42, qid), sprig_engine::UnitId(42));
    }
    s.write(&WriteBatch {
        queue: 1,
        lane: 0,
        epoch: 1,
        outbox: vec![out(1, OutKind::Publish)],
        state: LaneState {
            next_seq: 6,
            ready_count: 5,
            ..LaneState::default()
        },
        ..WriteBatch::default()
    })
    .await
    .unwrap();
    split_queues(&e, 42);
    let shard_of = |qid: u64| if rules::queue_slot(qid) < 512 { 2 } else { 3 };
    let mut both = [0u32; 2];
    for &qid in &queues {
        let sh = shard_of(qid);
        both[usize::try_from(sh - 2).unwrap()] += 1;
        assert_eq!(queue_unit(&e, 42, qid), shard_unit(42, sh).unwrap());
        assert_eq!(s.load(qid, 0, None, 100).await.unwrap(), five(qid));
        assert_eq!(s.stored(qid).await.unwrap(), 5);
        assert_eq!(
            s.existing(qid, &[id(qid * 100 + 1), id(9)]).await.unwrap(),
            vec![id(qid * 100 + 1)]
        );
    }
    assert!(
        both[0] > 0 && both[1] > 0,
        "both shards hold queues: {both:?}"
    );
    // The outbox stayed home.
    assert_eq!(s.outbox(10).await.unwrap().len(), 1);
    // A takeover in the shard unit (it may still be being born: retried).
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let c = loop {
        match s.claim(1, 0).await {
            Ok(c) => break c,
            Err(err) if std::time::Instant::now() < deadline => {
                let _ = err;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(err) => panic!("claim after the split: {err:?}"),
        }
    };
    assert_eq!((c.epoch, c.count, c.state.next_seq), (2, 5, 6));
    // The old epoch is fenced; the new one writes: a delete, a dead letter
    // (its outbox row lands in the queue's shard, SE1657), a new message.
    let dead = five(1);
    let stale = s
        .write(&WriteBatch {
            queue: 1,
            lane: 0,
            epoch: 1,
            deletes: vec![r(&dead[0])],
            state: c.state,
            ..WriteBatch::default()
        })
        .await;
    assert!(matches!(stale, Err(StoreError::Fenced)), "{stale:?}");
    let home = sprig_engine::UnitId(42);
    let home_applied = e.consensus().applied_index(home);
    s.write(&WriteBatch {
        queue: 1,
        lane: 0,
        epoch: 2,
        inserts: vec![msg(0, 0, 6, 106)],
        deletes: vec![r(&dead[0]), r(&dead[1])],
        outbox: vec![out(2, OutKind::DeadLetter)],
        state: LaneState {
            next_seq: 7,
            ready_count: 4,
            ..LaneState::default()
        },
        ..WriteBatch::default()
    })
    .await
    .unwrap();
    let left = s.load(1, 0, None, 100).await.unwrap();
    assert_eq!(
        left.iter().map(|m| m.seq).collect::<Vec<_>>(),
        vec![3, 4, 5, 6]
    );
    // Nothing went to the tenant's unit: the dead letter is in the
    // queue's own unit, in that shard's outbox part.
    assert_eq!(e.consensus().applied_index(home), home_applied);
    assert_eq!(s.outbox(10).await.unwrap().len(), 1);
    assert_eq!(s.outbox_parts(), vec![0, 2, 3]);
    let part = shard_of(1);
    let dl = s.outbox_part(part, 10).await.unwrap();
    assert_eq!(
        dl.iter().map(|r| r.out_id).collect::<Vec<_>>(),
        vec![out(2, OutKind::DeadLetter).out_id]
    );
    assert!(s.outbox_part(5 - part, 10).await.unwrap().is_empty());
    assert_eq!(
        s.outbox_head().await.unwrap(),
        Some(out(1, OutKind::Publish).out_id.min(dl[0].out_id))
    );
    s.outbox_part_done(part, &[dl[0].out_id]).await.unwrap();
    assert!(s.outbox_part(part, 10).await.unwrap().is_empty());
    assert_eq!(e.consensus().applied_index(home), home_applied);
    // The SQL path's acknowledgement names the queue's placed keys.
    let ops = s.txn_ack(1, &dead[2].msg_id).unwrap().unwrap();
    for op in ops {
        let sprig_queues::enginestore::TxnOp::Delete(k) = op else {
            panic!("a delete");
        };
        assert_eq!(k[8..12], shard_of(1).to_be_bytes());
    }
    // The ledger trim per part: the tenant unit's copies are retired, each
    // shard's part trims its own queues' (SE1657); a drop clears the
    // queue's shard.
    assert_eq!(s.purge_ledger_part(0, i64::MAX, i64::MAX).await.unwrap(), 0);
    let mut trimmed = 0;
    for p in [2, 3] {
        trimmed += s.purge_ledger_part(p, i64::MAX, i64::MAX).await.unwrap();
    }
    assert_eq!(trimmed, 16);
    assert_eq!(s.purge_ledger(i64::MAX, i64::MAX).await.unwrap(), 0);
    s.drop_queue(1).await.unwrap();
    assert!(s.load(1, 0, None, 100).await.unwrap().is_empty());
    assert_eq!(s.stored(2).await.unwrap(), 5);
}

/// SE1659's fake remote: node B's reads served by node A's store
/// (`read_here`), as the gateway's `QueuePeer.Browse` does; `copy` says
/// whether B holds a copy of the queue's unit.
struct ToA {
    a: Arc<sprig_queues::enginestore::EngineMsgStore>,
    copy: bool,
    asked: std::sync::atomic::AtomicU64,
    /// The next read names this shard instead of the caller's (a caller
    /// that placed the queue before a re-split).
    stale_once: std::sync::Mutex<Option<u32>>,
}

impl ToA {
    fn new(a: &Arc<sprig_queues::enginestore::EngineMsgStore>, copy: bool) -> Arc<Self> {
        Arc::new(Self {
            a: Arc::clone(a),
            copy,
            asked: std::sync::atomic::AtomicU64::new(0),
            stale_once: std::sync::Mutex::new(None),
        })
    }

    fn asked(&self) -> u64 {
        self.asked.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl sprig_queues::enginestore::RemoteReads for ToA {
    fn copy_here(&self, _unit: sprig_engine::UnitId) -> bool {
        self.copy
    }

    fn read(
        &self,
        _tenant: u64,
        _db: u32,
        queue: u64,
        shard: u32,
        read: sprig_queues::enginestore::QueueRead,
    ) -> futures::future::BoxFuture<
        'static,
        Result<sprig_queues::enginestore::QueueReadAnswer, StoreError>,
    > {
        self.asked
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let shard = self.stale_once.lock().unwrap().take().unwrap_or(shard);
        let a = Arc::clone(&self.a);
        Box::pin(async move { a.read_here(queue, shard, read).await })
    }

    fn read_blocking(
        &self,
        tenant: u64,
        db: u32,
        queue: u64,
        shard: u32,
        read: sprig_queues::enginestore::QueueRead,
    ) -> Result<sprig_queues::enginestore::QueueReadAnswer, StoreError> {
        let f = self.read(tenant, db, queue, shard, read);
        std::thread::scope(|s| {
            s.spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(f)
            })
            .join()
            .unwrap()
        })
    }
}

/// SE1659: a node holding no copy of a queue's unit reads its messages on
/// the node leading it: `browse` (the queue as a table), `load`
/// (`mq_browse`) and `stored` (`mq_info`) give that node's rows. A node
/// with a copy reads its own store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_without_a_copy_reads_a_queue_on_its_leader() {
    let (da, db) = (Dir::new("remote-a"), Dir::new("remote-b"));
    let (dc, dd) = (Dir::new("remote-c"), Dir::new("remote-d"));
    let qa = EngineQueues::new(engine(&da.0), Durability::Local);
    let a = qa.store(42, 1);
    let c = a.claim(7, 0).await.unwrap();
    let c1 = a.claim(7, 1).await.unwrap();
    let lane0: Vec<StoredMsg> = (1..=30).map(|n| msg(0, u8::from(n > 20), n, n)).collect();
    let lane1: Vec<StoredMsg> = (1..=5).map(|n| msg(1, 0, n, 100 + n)).collect();
    for (lane, epoch, ms) in [(0u16, c.epoch, &lane0), (1, c1.epoch, &lane1)] {
        a.write(&WriteBatch {
            queue: 7,
            lane,
            epoch,
            inserts: ms.clone(),
            state: LaneState {
                next_seq: 100,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
    }
    let all_a = a.browse(7, None, 1000).unwrap();
    assert_eq!(all_a.len(), 35);

    // Node B: an empty store of its own.
    let qb = EngineQueues::new(engine(&db.0), Durability::Local);
    let b = qb.store(42, 1);
    assert!(b.browse(7, None, 1000).unwrap().is_empty(), "B's own store");
    let remote = ToA::new(&a, false);
    qb.set_remote_reads(Arc::clone(&remote) as Arc<dyn sprig_queues::enginestore::RemoteReads>);
    // Every lane, from a thread that can't await, in pages.
    assert_eq!(b.browse(7, None, 1000).unwrap(), all_a);
    let first = b.browse(7, None, 10).unwrap();
    let last = first.last().map(|m| (m.lane, m.pclass, m.seq));
    assert_eq!(b.browse(7, last, 1000).unwrap(), all_a[10..].to_vec());
    // One lane, as mq_browse and the owner load it.
    assert_eq!(
        b.load(7, 0, None, 1000).await.unwrap(),
        a.load(7, 0, None, 1000).await.unwrap()
    );
    assert_eq!(
        b.load(7, 0, Some((0, 10)), 5).await.unwrap(),
        a.load(7, 0, Some((0, 10)), 5).await.unwrap()
    );
    assert_eq!(b.load(7, 1, None, 1000).await.unwrap(), lane1);
    // The count, as mq_info takes it.
    assert_eq!(b.stored(7).await.unwrap(), 35);
    assert_eq!(remote.asked(), 7);

    // With a copy, B reads its own store (empty here): no remote read.
    let qc = EngineQueues::new(engine(&dc.0), Durability::Local);
    let own = ToA::new(&a, true);
    qc.set_remote_reads(Arc::clone(&own) as Arc<dyn sprig_queues::enginestore::RemoteReads>);
    let cs = qc.store(42, 1);
    assert!(cs.browse(7, None, 1000).unwrap().is_empty());
    assert_eq!(cs.stored(7).await.unwrap(), 0);
    assert_eq!(own.asked(), 0);

    // A node without a copy refuses to serve one (the caller looks the
    // leader up again).
    let none = ToA::new(&a, false);
    let qd = EngineQueues::new(engine(&dd.0), Durability::Local);
    qd.set_remote_reads(none as Arc<dyn sprig_queues::enginestore::RemoteReads>);
    assert!(
        qd.store(42, 1)
            .read_here(7, 0, sprig_queues::enginestore::QueueRead::Stored)
            .await
            .is_err()
    );
}

/// Shard 2 of the tenant's queues split again into shards 5 and 6, on
/// `e` (job 92).
fn resplit_shard_2(e: &Engine, tenant: u64, cut: bool) {
    use sprig_engine::shards::{Placement, SplitCmd, SplitSpec, Target, rules, shard_unit};
    let unit = shard_unit(tenant, 2).unwrap();
    let job = 92;
    let object = sprig_engine::keys::QUEUES_OBJECT;
    if e.split_state(unit).is_none() {
        let spec = SplitSpec {
            job,
            tenant,
            sources: vec![2],
            objects: vec![object],
            targets: vec![
                Target { lo: 0, shard: 5 },
                Target {
                    lo: rules::queue_slot_hash(256),
                    shard: 6,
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
    }
    if cut {
        e.propose_cutover(unit, job, vec![1], 0, Durability::Local)
            .unwrap()
            .wait_applied()
            .unwrap();
    }
}

/// SE1659: a read of a queue's messages for a node without a copy is
/// answered by the queue's shard only while that shard holds the queue. A
/// re-split being built still answers; once it cut over, a read naming
/// the old shard is refused (`Fenced`, never answered from the retired
/// span) and the caller places the queue again and reads its new shard:
/// a read racing the re-split gives the queue's messages, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_racing_a_resplit_of_its_shard_is_refused_and_placed_again() {
    use sprig_engine::shards::rules;
    use sprig_queues::enginestore::{QueueRead, QueueReadAnswer, RemoteReads, queue_unit};
    let d = Dir::new("reroute");
    let e = engine(&d.0);
    let qa = EngineQueues::new(e.clone(), Durability::Local);
    let a = qa.store(42, 1);
    let five =
        |qid: u64| -> Vec<StoredMsg> { (1..=5).map(|n| msg(0, 0, n, qid * 100 + n)).collect() };
    let queues: Vec<u64> = (1..=16).collect();
    for &qid in &queues {
        a.claim(qid, 0).await.unwrap();
        a.write(&WriteBatch {
            queue: qid,
            lane: 0,
            epoch: 1,
            inserts: five(qid),
            state: LaneState {
                next_seq: 6,
                ready_count: 5,
                ..LaneState::default()
            },
            ..WriteBatch::default()
        })
        .await
        .unwrap();
    }
    split_queues(&e, 42);
    let qid = *queues
        .iter()
        .find(|q| rules::queue_slot(**q) < 512)
        .expect("a queue in shard 2");
    // Node B: the same map (it holds the tenant's unit), no copy of the
    // queues' shards: every read goes to A's `read_here`.
    let qb = EngineQueues::new(e.clone(), Durability::Local);
    let remote = ToA::new(&a, false);
    qb.set_remote_reads(Arc::clone(&remote) as Arc<dyn RemoteReads>);
    let b = qb.store(42, 1);
    assert_eq!(b.load(qid, 0, None, 100).await.unwrap(), five(qid));
    assert_eq!(remote.asked(), 1);

    // The re-split being built: shard 2 still answers.
    resplit_shard_2(&e, 42, false);
    assert_eq!(
        a.read_here(qid, 2, QueueRead::Stored).await.unwrap(),
        QueueReadAnswer::Count(5)
    );
    // Cut over: shard 2 no longer answers for the queue.
    resplit_shard_2(&e, 42, true);
    let now = queue_unit(&e, 42, qid);
    assert_ne!(now, sprig_engine::shards::shard_unit(42, 2).unwrap());
    assert!(matches!(
        a.read_here(qid, 2, QueueRead::Stored).await,
        Err(StoreError::Fenced)
    ));
    // Nor does the tenant's unit, whose queues split out of it.
    assert!(matches!(
        a.read_here(qid, 0, QueueRead::Stored).await,
        Err(StoreError::Fenced)
    ));
    // A read placed before the cutover (it names shard 2) is refused, and
    // placed again: the new shard answers, async and blocking.
    *remote.stale_once.lock().unwrap() = Some(2);
    let t0 = std::time::Instant::now();
    loop {
        // The new shards may still be being born.
        match b.stored(qid).await {
            Ok(n) => {
                assert_eq!(n, 5);
                break;
            }
            Err(err) => {
                assert!(t0.elapsed() < Duration::from_secs(20), "{err:?}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    assert!(
        remote.asked() >= 3,
        "the refused read and the re-placed one"
    );
    *remote.stale_once.lock().unwrap() = Some(2);
    let asked = remote.asked();
    assert_eq!(b.browse(qid, None, 100).unwrap(), five(qid));
    assert_eq!(remote.asked(), asked + 2);
    assert_eq!(b.load(qid, 0, None, 100).await.unwrap(), five(qid));
}
