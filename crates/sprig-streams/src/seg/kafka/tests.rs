//! Topic records another node writes into the owner's unit through the
//! remote participant (SE2269): two engines in one process, the second
//! routing the tenant's unit to the first (the gateway's `UnitPeer` does
//! the same between nodes, with sessions on any node). The owner's
//! [`EngineStreams`] trusts what it read of the records while it owns the
//! unit, as a leader does under its epoch.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use bytes::Bytes;
use sprig_engine::log::SyncMode;
use sprig_engine::txn::participant::{Done, OtherShare};
use sprig_engine::txn::{
    LockOp, LockReply, LockRequest, OutcomeReq, PartRef, PartResult, PrepareReq, RemoteOutcome,
    ResolveReq, TxnOptions, UnitParticipant,
};
use sprig_engine::{Engine, EngineConfig, Ts, WeakEngine};
use sprig_proto_kafka::topics::TopicDefaults;

use super::super::records::{StreamRecords, TopicRecord, topic_key};
use super::super::testing::TempDir;
use super::{EngineStreams, FIRST_STREAM_ID};
use crate::seg::SegConfig;

const TENANT: u64 = 7;

/// Serves the tenant's unit from its owner's engine. On the owner itself
/// (`far` false) it is never asked.
struct ToOwner {
    owner: WeakEngine,
    far: bool,
}

impl ToOwner {
    fn to(&self) -> Engine {
        self.owner.upgrade().expect("the owner is open")
    }
}

impl UnitParticipant for ToOwner {
    fn lock(
        &self,
        at: &PartRef,
        op: LockOp,
        _interrupted: &(dyn Fn() -> bool + Sync),
    ) -> PartResult<LockReply> {
        self.to().part_lock(at, op)
    }
    fn prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<Ts> {
        self.to().part_prepare(at, req)
    }
    fn commit(&self, at: &PartRef, req: &PrepareReq, others: &[OtherShare]) -> PartResult<Ts> {
        self.to().part_commit(at, req, others)
    }
    fn release(&self, at: &PartRef, interrupt_only: bool) {
        self.to().part_release(at, interrupt_only);
    }
    fn resolve(&self, req: ResolveReq, done: Done<bool>) {
        done(self.to().part_resolve(&req).unwrap_or(false));
    }
    fn outcome(&self, req: OutcomeReq, done: Done<Option<RemoteOutcome>>) {
        done(self.to().anchor_outcome(&req).ok());
    }
    fn serves(&self, unit: u64) -> Option<bool> {
        Some(self.far && unit == Engine::unit_of_tenant(TENANT).0)
    }
}

/// The owner's streams, and the records as the other node writes them.
struct Two {
    streams: EngineStreams,
    elsewhere: StreamRecords,
    other: Engine,
    _owner: Engine,
    _dir: TempDir,
}

fn two() -> Two {
    let dir = TempDir::new("records-elsewhere");
    let open = |name: &str| {
        let mut c = EngineConfig::new(dir.path().join(name));
        c.checkpoint_interval = std::time::Duration::ZERO;
        c.log.sync = SyncMode::Off;
        c.budget.engine_mb = 64;
        Engine::open(c).unwrap()
    };
    let (owner, other) = (open("owner"), open("other"));
    for (e, far) in [(&owner, false), (&other, true)] {
        e.set_unit_participant(Some(Arc::new(ToOwner {
            owner: owner.downgrade(),
            far,
        })));
        e.set_remote_participant(true);
        e.set_sessions_anywhere(true);
    }
    let streams = EngineStreams::open(
        &owner,
        dir.path().join("streams"),
        SegConfig::default(),
        TopicDefaults::default(),
    )
    .unwrap();
    Two {
        streams,
        elsewhere: StreamRecords::with_first_id(other.clone(), FIRST_STREAM_ID),
        other,
        _owner: owner,
        _dir: dir,
    }
}

fn rec(name: &str, partitions: i32) -> TopicRecord {
    TopicRecord {
        name: name.into(),
        stream_id: 0,
        partitions,
        retention_ms: None,
        retention_bytes: None,
        compact: None,
        max_message_bytes: None,
        delete_retention_ms: None,
        created_ms: 1,
        key_columns: Vec::new(),
    }
}

fn name_of(s: &EngineStreams, id: u64) -> Option<String> {
    s.topic_by_id(TENANT, id).unwrap().map(|r| r.name)
}

fn id_of(s: &EngineStreams, name: &str) -> Option<u64> {
    s.topic(TENANT, name).unwrap().map(|r| r.stream_id)
}

/// SE2269 (a): a member's instance made by a node that doesn't lead the
/// member's unit was refused by the leader with 39940 until its epoch
/// changed. The owner finds it by id and by name; and a record written
/// without moving the generation (a node of an older version) is found
/// too, a miss reading the records again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_made_by_a_node_that_doesnt_own_the_unit_is_found_on_its_owner() {
    let t = two();
    let first = t
        .streams
        .create(TENANT, rec("db.first", 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        name_of(&t.streams, first.stream_id).as_deref(),
        Some("db.first")
    );
    let made = t
        .elsewhere
        .create(TENANT, rec("db.elsewhere", 2))
        .await
        .unwrap()
        .expect("a new name");
    assert!(
        made.stream_id > first.stream_id,
        "the owner's counter gave its id"
    );
    assert_eq!(
        t.streams
            .records()
            .topic(TENANT, "db.elsewhere")
            .unwrap()
            .map(|r| r.stream_id),
        Some(made.stream_id),
        "committed in the owner's unit"
    );
    assert_eq!(
        name_of(&t.streams, made.stream_id).as_deref(),
        Some("db.elsewhere"),
        "the owner finds it by id (stream_peer::serve's lookup)"
    );
    assert_eq!(id_of(&t.streams, "db.elsewhere"), Some(made.stream_id));
    // A record put by a writer that doesn't move the generation.
    let mut older = rec("db.older", 1);
    older.stream_id = made.stream_id + 100;
    let mut x = t.other.begin(TxnOptions::mysql()).unwrap();
    let k = Bytes::from(topic_key(TENANT, "db.older"));
    x.lock(&k, LockRequest::write()).await.unwrap();
    x.put(k.to_vec(), serde_json::to_vec(&older).unwrap())
        .unwrap();
    let gate = x.reply_gate();
    x.commit().unwrap().wait_async().await.unwrap();
    gate.wait_async().await.unwrap();
    assert_eq!(
        name_of(&t.streams, older.stream_id).as_deref(),
        Some("db.older"),
        "a miss on the owner reads the records again"
    );
}

/// SE2269 (b), `engine_only_live`'s `streams_take_appends_after_others_were_dropped`:
/// the owner read a stream's record; another node drops it and creates
/// the name again (DROP DATABASE, CREATE DATABASE, CREATE STREAM). The
/// owner answers the new record only, never the dropped one, and sees the
/// other node's later change of it and its drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_dropped_and_made_again_elsewhere_is_never_answered_stale() {
    let t = two();
    let a1 = t
        .elsewhere
        .create(TENANT, rec("db.a", 2))
        .await
        .unwrap()
        .unwrap();
    // The owner reads the records (as when it takes the unit).
    t.streams.forget_tenant(TENANT);
    assert_eq!(id_of(&t.streams, "db.a"), Some(a1.stream_id));
    assert!(t.elsewhere.delete(TENANT, "db.a").await.unwrap().is_some());
    let a2 = t
        .elsewhere
        .create(TENANT, rec("db.a", 2))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(a2.stream_id, a1.stream_id, "stream ids aren't reused");
    assert_eq!(
        id_of(&t.streams, "db.a"),
        Some(a2.stream_id),
        "only the new stream's record"
    );
    assert_eq!(
        name_of(&t.streams, a1.stream_id),
        None,
        "the dropped stream is gone"
    );
    let mut wider = a2.clone();
    wider.partitions = 4;
    assert!(t.elsewhere.update(TENANT, &wider).await.unwrap());
    assert_eq!(
        t.streams
            .topic_by_id(TENANT, a2.stream_id)
            .unwrap()
            .map(|r| r.partitions),
        Some(4),
        "the other node's change of partitions"
    );
    assert!(t.elsewhere.delete(TENANT, "db.a").await.unwrap().is_some());
    assert_eq!(id_of(&t.streams, "db.a"), None);
    assert!(t.streams.topics(TENANT).unwrap().is_empty());
}

/// The generation moves by one with every create, update and delete,
/// on whichever node it runs, and not for a write that changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_records_generation_moves_with_every_write_wherever_it_runs() {
    let t = two();
    let g = || t.streams.records().generation(TENANT).unwrap();
    assert_eq!(g(), 0);
    let x = t
        .streams
        .create(TENANT, rec("db.x", 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g(), 1);
    let y = t
        .elsewhere
        .create(TENANT, rec("db.y", 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g(), 2);
    assert!(
        t.elsewhere
            .create(TENANT, rec("db.y", 3))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(g(), 2, "a name taken writes nothing");
    let mut x3 = x.clone();
    x3.partitions = 3;
    assert!(t.elsewhere.update(TENANT, &x3).await.unwrap());
    assert_eq!(g(), 3);
    assert!(
        t.streams
            .drop_stream(TENANT, &y.name)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(g(), 4);
    assert!(t.elsewhere.delete(TENANT, "db.y").await.unwrap().is_none());
    assert_eq!(g(), 4, "a record already gone writes nothing");
    // The owner's own writes and the other node's: all seen.
    assert_eq!(
        t.streams
            .topics(TENANT)
            .unwrap()
            .iter()
            .map(|r| (r.name.as_str(), r.partitions))
            .collect::<Vec<_>>(),
        vec![("db.x", 3)]
    );
}
