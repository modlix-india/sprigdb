use super::*;
use sprig_api::proto::internal::UnitIngestEntry;

const MIB: u64 = 1 << 20;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// SE1667: the pace starts at the setting, measures its base over the
/// first batches, halves while the window's p99 is above 1.5 times the
/// base (never below the floor), and climbs back by an eighth of the
/// setting while it is below 1.2 times.
#[test]
fn the_pace_halves_under_slow_commits_and_climbs_back() {
    let mut p = Pace::new(0, 16 * MIB, 0);
    assert_eq!((p.rate, p.base_us), (16 * MIB, 0));
    for _ in 0..WARM {
        p.observe(ms(2));
    }
    assert_eq!(p.base_us, 2000, "the base is the first batches' p99");
    // Commits at 1.4x: no change.
    for _ in 0..WINDOW {
        p.observe(Duration::from_micros(2800));
    }
    assert_eq!(p.rate, 16 * MIB);
    // At 2x: halved once a window's worth of batches shows it.
    for _ in 0..WARM {
        p.observe(ms(4));
    }
    assert_eq!(p.rate, 8 * MIB);
    for _ in 0..WARM {
        p.observe(ms(4));
    }
    assert_eq!(p.rate, 4 * MIB);
    // Never below the floor.
    for _ in 0..20 * WARM {
        p.observe(ms(40));
    }
    assert_eq!(p.rate, FLOOR);
    // Back under 1.2x: up by an eighth of the setting per batch, to it.
    p.observe(ms(2));
    for _ in 0..WINDOW {
        p.observe(ms(2));
    }
    assert_eq!(p.rate, 16 * MIB);
    // A pace carried over from an earlier call keeps its rate and base.
    let q = Pace::new(3 * MIB, 16 * MIB, 2000);
    assert_eq!((q.rate, q.base_us), (3 * MIB, 2000));
    // A rate above a lowered setting comes down to it.
    assert_eq!(Pace::new(16 * MIB, 4 * MIB, 0).rate, 4 * MIB);
}

/// The wait keeps the bytes written at the pace.
#[test]
fn the_wait_spreads_bytes_at_the_rate() {
    let p = Pace::new(MIB, MIB, 0);
    assert_eq!(p.wait(MIB, Duration::ZERO), Duration::from_secs(1));
    assert_eq!(p.wait(MIB, ms(400)), ms(600));
    assert_eq!(p.wait(MIB, ms(1500)), Duration::ZERO);
    assert_eq!(p.wait(0, Duration::ZERO), Duration::ZERO);
}

fn key(tenant: u64, shard: u32) -> Vec<u8> {
    let mut k = tenant.to_be_bytes().to_vec();
    k.extend_from_slice(&shard.to_be_bytes());
    k.extend_from_slice(&[0, 0, 0, 9, 1, 2]);
    k
}

/// The tenant wall: an ingest names one of its tenant's units and keys
/// inside that unit; a backfill names the unit of its shard.
#[test]
fn ingests_and_backfills_stay_inside_their_tenant_and_unit() {
    let t = 77;
    let s3 = source_unit(t, 3);
    assert_eq!(source_unit(t, 0), t);
    assert_eq!(source_unit(t, 1), t, "shard 1 stays in the tenant's unit");
    assert_ne!(s3, t);
    let ingest = |unit: u64, keys: Vec<Vec<u8>>| UnitIngestRequest {
        tenant: t,
        unit,
        job: 1,
        at_ts: 5,
        split_epoch: 0,
        entries: keys
            .into_iter()
            .map(|key| UnitIngestEntry {
                key,
                value: vec![1],
            })
            .collect(),
    };
    assert!(check_ingest(&ingest(t, vec![key(t, 0), key(t, 1)])).is_ok());
    assert!(check_ingest(&ingest(s3, vec![key(t, 3)])).is_ok());
    assert!(
        check_ingest(&ingest(s3, vec![key(t, 4)])).is_err(),
        "another shard's key"
    );
    assert!(
        check_ingest(&ingest(t, vec![key(t + 1, 0)])).is_err(),
        "another tenant's key"
    );
    assert!(
        check_ingest(&ingest(source_unit(t + 1, 3), vec![])).is_err(),
        "another tenant's unit"
    );
    let backfill = |unit: u64, shard: u32| UnitBackfillRequest {
        tenant: t,
        unit,
        shard,
        ..UnitBackfillRequest::default()
    };
    assert!(check_backfill(&backfill(s3, 3)).is_ok());
    assert!(check_backfill(&backfill(t, 0)).is_ok());
    assert!(check_backfill(&backfill(t, 3)).is_err());
    assert!(check_backfill(&backfill(s3, 4)).is_err());
}

/// A snapshot ahead of this node's views (the job's floor, taken on
/// another node) is read only once they catch up: the clock is raised to
/// it, so the node's next commit takes a later timestamp.
#[tokio::test]
async fn a_snapshot_ahead_of_this_node_waits_for_its_views() {
    let dir = std::env::temp_dir().join(format!("sprig-bp-catchup-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = sprig_engine::EngineConfig::new(&dir);
    cfg.store = sprig_engine::StoreKind::Mem;
    cfg.checkpoint_interval = Duration::ZERO;
    let eng = sprig_engine::Engine::open(cfg).unwrap();
    let now = eng.txn_shared().visible_ts().0;
    catch_up(&eng, now).await.unwrap();
    let ahead = now + (50 << 16);
    catch_up(&eng, ahead).await.unwrap();
    assert!(eng.txn_shared().visible_ts().0 >= ahead);
    let mut t = eng.begin(TxnOptions::default()).unwrap();
    t.put(key(7, 0), b"v".to_vec()).unwrap();
    let ticket = t.commit().unwrap();
    assert!(
        ticket.cts().0 > ahead,
        "a commit after the catch-up is above it"
    );
    ticket.wait().unwrap();
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
