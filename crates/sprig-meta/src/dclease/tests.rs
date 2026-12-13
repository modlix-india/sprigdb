use std::sync::Arc;
use std::time::Duration;

use serde_json::Map;
use sprig_common::ids::DcId;
use sprig_common::time::Clock;

use super::*;
use crate::session::TokioClock;
use crate::{MemStore, Tier};

fn dc() -> DcId {
    DcId::new("fra1").expect("dc")
}

async fn store_with(state: &str) -> (MemStore, Arc<dyn MetaStore>, Arc<dyn Clock>) {
    let clock: Arc<dyn Clock> = Arc::new(TokioClock::new());
    let mem = MemStore::with_clock(Tier::Global, Arc::clone(&clock));
    let store: Arc<dyn MetaStore> = Arc::new(mem.clone());
    put_state(&store, state, 4).await;
    (mem, store, clock)
}

async fn put_state(store: &Arc<dyn MetaStore>, state: &str, epoch: u64) {
    let rec = Record::new(DcRecord {
        dc_id: dc(),
        kind: "full".into(),
        state: state.into(),
        dc_epoch: epoch,
        tags: Map::new(),
        global_voter: true,
    });
    store
        .txn(Txn {
            when: vec![],
            then: vec![Op::Put {
                key: dc_key(&dc()).expect("key"),
                value: rec.encode().expect("encode"),
                lease: None,
            }],
            otherwise: vec![],
        })
        .await
        .expect("put");
}

async fn set_state(store: &Arc<dyn MetaStore>, state: &str) {
    let kv = store
        .get(&dc_key(&dc()).expect("key"), Consistency::Linearizable)
        .await
        .expect("get")
        .expect("dc");
    let mut rec = Record::<DcRecord>::decode(&kv.value).expect("decode");
    rec.body.state = state.into();
    store
        .txn(Txn {
            when: vec![],
            then: vec![Op::Put {
                key: dc_key(&dc()).expect("key"),
                value: rec.encode().expect("encode"),
                lease: None,
            }],
            otherwise: vec![],
        })
        .await
        .expect("put");
}

fn lease(store: &Arc<dyn MetaStore>, clock: &Arc<dyn Clock>, holder: &str) -> DcLease {
    DcLease::new(
        dc(),
        holder,
        Arc::clone(store),
        Arc::clone(clock),
        DcLeaseOpts::default(),
    )
}

#[tokio::test(start_paused = true)]
async fn the_leader_takes_the_lease_and_raises_the_epoch() {
    let (_mem, store, clock) = store_with("active").await;
    let l = lease(&store, &clock, "c1");
    assert!(l.permit().fenced, "no lease yet");
    l.tick(false).await.expect("tick");
    assert!(l.permit().fenced, "a follower doesn't take a lease");
    l.tick(true).await.expect("tick");
    assert_eq!(l.dc_epoch(), Some(5));
    let p = l.permit();
    assert!(!p.fenced);
    assert_eq!(p.dc_epoch, 5);
    assert_eq!(p.valid_ms, 5000, "min(ttl/2, ttl - fence_lead)");
    let kv = store
        .get(&lease_key(&dc()).expect("key"), Consistency::Linearizable)
        .await
        .expect("get")
        .expect("lease key");
    assert!(kv.lease.is_some(), "the key is bound to the lease");
    let rec = Record::<DcLeaseRecord>::decode(&kv.value).expect("decode");
    assert_eq!(rec.body.dc_epoch, 5);
    assert_eq!(rec.body.holder, "c1");
}

#[tokio::test(start_paused = true)]
async fn a_keeper_is_settled_only_after_a_round_succeeds() {
    let (_mem, store, clock) = store_with("active").await;
    let l = lease(&store, &clock, "ctl-1");
    assert!(!l.settled(), "a new keeper hasn't read the lease");
    assert!(l.permit().fenced, "its permit would be a refusal");
    l.tick(true).await.expect("tick");
    assert!(l.settled());
    assert!(!l.permit().fenced);
    // A follower that adopts the lease is settled too.
    let f = lease(&store, &clock, "ctl-2");
    assert!(!f.settled());
    f.tick(false).await.expect("tick");
    assert!(f.settled());
    assert!(!f.permit().fenced);
}

#[tokio::test(start_paused = true)]
async fn followers_adopt_and_renew_the_same_lease() {
    let (_mem, store, clock) = store_with("active").await;
    let (a, b) = (lease(&store, &clock, "c1"), lease(&store, &clock, "c2"));
    a.tick(true).await.expect("tick");
    b.tick(false).await.expect("tick");
    assert_eq!(b.dc_epoch(), Some(5));
    assert!(!b.permit().fenced);
    // Only b renews from now on; the lease stays alive.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(2500)).await;
        b.tick(false).await.expect("tick");
    }
    assert!(!b.permit().fenced, "b's keep-alives keep the shared lease");
    assert!(
        a.permit().fenced,
        "a stopped renewing: its own deadline passed"
    );
}

#[tokio::test(start_paused = true)]
async fn permits_end_fence_lead_before_etcd_can_expire_the_lease() {
    let (mem, store, clock) = store_with("active").await;
    let l = lease(&store, &clock, "c1");
    l.tick(true).await.expect("tick");
    let last_ok = clock.now();
    mem.set_unavailable(true);
    let mut fenced_at = None;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let _ = l.tick(true).await;
        if fenced_at.is_none() && l.permit().fenced {
            fenced_at = Some(clock.now() - last_ok);
        }
    }
    let at = fenced_at.expect("fenced");
    assert!(at <= Duration::from_millis(7000), "fenced after {at:?}");
    assert!(at >= Duration::from_millis(6500), "fenced after {at:?}");
}

#[tokio::test(start_paused = true)]
async fn no_permits_unless_active_or_joining() {
    let (_mem, store, clock) = store_with("active").await;
    let l = lease(&store, &clock, "c1");
    l.tick(true).await.expect("tick");
    assert!(!l.permit().fenced);
    for state in ["suspect", "failed", "returning", "draining"] {
        set_state(&store, state).await;
        l.tick(true).await.expect("tick");
        let expect_fenced = state != "draining";
        assert_eq!(l.permit().fenced, expect_fenced, "{state}");
    }
    set_state(&store, "joining").await;
    l.tick(true).await.expect("tick");
    assert!(!l.permit().fenced);
}

#[tokio::test(start_paused = true)]
async fn an_expired_lease_is_taken_again_with_a_new_epoch() {
    let (mem, store, clock) = store_with("active").await;
    let l = lease(&store, &clock, "c1");
    l.tick(true).await.expect("tick");
    mem.set_unavailable(true);
    tokio::time::sleep(Duration::from_secs(12)).await;
    let _ = l.tick(true).await;
    assert!(l.permit().fenced);
    mem.set_unavailable(false);
    // etcd expired the lease meanwhile: the key is gone.
    assert!(
        store
            .get(&lease_key(&dc()).expect("key"), Consistency::Linearizable)
            .await
            .expect("get")
            .is_none()
    );
    l.tick(true).await.expect("tick");
    assert_eq!(l.dc_epoch(), Some(6), "a new lease, a new epoch");
    assert!(!l.permit().fenced);
}

#[tokio::test(start_paused = true)]
async fn without_self_fencing_permits_stay_valid() {
    let (mem, store, clock) = store_with("active").await;
    let opts = DcLeaseOpts {
        self_fence: false,
        ..DcLeaseOpts::default()
    };
    let l = DcLease::new(dc(), "c1", Arc::clone(&store), Arc::clone(&clock), opts);
    l.tick(true).await.expect("tick");
    mem.set_unavailable(true);
    tokio::time::sleep(Duration::from_secs(30)).await;
    let _ = l.tick(true).await;
    assert!(!l.permit().fenced);
}

/// A controller's clock that can stand still while true time (tokio's,
/// which etcd here counts its leases in) goes on: a VM frozen and thawed,
/// both its clocks stopped (the case no clock evidence shows).
struct Frozen {
    inner: TokioClock,
    /// Time the monotonic and the wall clock didn't count.
    lost: std::sync::Mutex<(Duration, Duration)>,
}

impl Frozen {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: TokioClock::new(),
            lost: std::sync::Mutex::new((Duration::ZERO, Duration::ZERO)),
        })
    }

    /// Both clocks stood still for `d`.
    fn freeze_for(&self, d: Duration) {
        let mut l = self.lost.lock().expect("lock");
        l.0 += d;
        l.1 += d;
    }

    /// Only the monotonic clock stood still (the wall clock was set right
    /// after the resume).
    fn lose_monotonic(&self, d: Duration) {
        self.lost.lock().expect("lock").0 += d;
    }
}

impl Clock for Frozen {
    fn now(&self) -> std::time::Instant {
        let lost = self.lost.lock().expect("lock").0;
        let now = self.inner.now();
        now.checked_sub(lost).unwrap_or(now)
    }
    fn wall(&self) -> SystemTime {
        self.inner.wall() - self.lost.lock().expect("lock").1
    }
}

fn confirming(store: &Arc<dyn MetaStore>, clock: Arc<dyn Clock>) -> DcLease {
    let o = DcLeaseOpts {
        confirm: true,
        ..DcLeaseOpts::default()
    };
    DcLease::new(dc(), "c1", Arc::clone(store), clock, o)
}

/// The lead's N3P-8 item (SE2104): a controller thawed after its DC lease
/// expired at etcd grants nothing on its pre-freeze view, cut off or not;
/// before, its stopped clock kept granting valid permits until its local
/// deadline.
#[tokio::test(start_paused = true)]
async fn a_thawed_controller_grants_nothing_on_its_pre_freeze_view() {
    let (mem, store, _etcd_clock) = store_with("active").await;
    let frozen = Frozen::new();
    let l = confirming(&store, frozen.clone());
    l.tick(true).await.expect("tick");
    let p = l.grant().await.expect("confirmed");
    assert!(!p.fenced);
    assert_eq!(p.valid_ms, 5000, "min(ttl/2, ttl - lead)");
    // Frozen 11 s (true time) with its clocks stopped: etcd expires the
    // 10 s lease meanwhile. Thawed, cut off from the global tier.
    tokio::time::sleep(Duration::from_secs(11)).await;
    frozen.freeze_for(Duration::from_secs(11));
    mem.set_unavailable(true);
    assert!(
        !l.permit().fenced,
        "its own view still says valid: what used to be granted"
    );
    assert!(l.grant().await.is_none(), "cut off: no grant at all");
    // Reachable again: the keep-alive finds the lease gone.
    mem.set_unavailable(false);
    let p = l.grant().await.expect("answered");
    assert!(p.fenced, "the lease ended: a refusal");
}

/// Each grant waits for a keep-alive sent after the request arrived;
/// requests arriving together share it.
#[tokio::test(start_paused = true)]
async fn grants_share_one_keep_alive_sent_after_they_arrived() {
    let (_mem, store, clock) = store_with("active").await;
    let l = Arc::new(confirming(&store, Arc::clone(&clock)));
    l.tick(true).await.expect("tick");
    let before = l.sent.load(Ordering::SeqCst);
    // A keep-alive in flight (MemStore answers at once, so the test holds
    // the one-in-flight lock): the three requests arrive meanwhile.
    let in_flight = l.confirming.lock().await;
    let answered = async move {
        tokio::task::yield_now().await;
        drop(in_flight);
    };
    let (a, b, c, ()) = tokio::join!(l.grant(), l.grant(), l.grant(), answered);
    for p in [a, b, c] {
        assert!(!p.expect("granted").fenced);
    }
    let used = l.sent.load(Ordering::SeqCst) - before;
    assert_eq!(used, 1, "{used} keep-alives for 3 grants");
}

/// Confirm off (one DC, or the switch off): a grant is exactly
/// `permit()`, with no keep-alive.
#[tokio::test(start_paused = true)]
async fn without_confirm_a_grant_is_the_permit() {
    let (_mem, store, clock) = store_with("active").await;
    let l = lease(&store, &clock, "c1");
    l.tick(true).await.expect("tick");
    let before = l.sent.load(Ordering::SeqCst);
    assert_eq!(l.grant().await, Some(l.permit()));
    assert_eq!(l.sent.load(Ordering::SeqCst), before);
}

/// N3P-8 at the controller: with confirm, its deadline also needs the wall
/// clock inside it; without, only the monotonic clock counts (as before).
#[tokio::test(start_paused = true)]
async fn a_wall_clock_set_forward_ends_the_controllers_permits() {
    let (_mem, store, _c) = store_with("active").await;
    let frozen = Frozen::new();
    let l = confirming(&store, frozen.clone());
    let plain = DcLease::new(
        dc(),
        "c2",
        Arc::clone(&store),
        frozen.clone(),
        DcLeaseOpts::default(),
    );
    l.tick(true).await.expect("tick");
    plain.tick(false).await.expect("tick");
    assert!(!l.permit().fenced && !plain.permit().fenced);
    // 8 s pass; the monotonic clock counted none of it, the wall clock was
    // set right: 8 s > ttl - lead = 7 s on the wall clock.
    tokio::time::sleep(Duration::from_secs(8)).await;
    frozen.lose_monotonic(Duration::from_secs(8));
    assert!(l.permit().fenced, "past its end on the wall clock");
    assert!(
        !plain.permit().fenced,
        "confirm off: monotonic only, as before"
    );
}

/// `sim_dc` seed 18000039 (SE2104): a grant's keep-alive runs beside the
/// round's, so its answer can come back after the round dropped the lease
/// (its deadline passed). That late answer must not set a deadline again:
/// with no lease held, the controller's own view stays a refusal.
#[tokio::test(start_paused = true)]
async fn a_late_keep_alive_answer_never_revives_a_dropped_lease() {
    let (_mem, store, clock) = store_with("active").await;
    let l = confirming(&store, clock);
    l.tick(true).await.expect("tick");
    let lease = l.lock().lease.expect("taken").0;
    // The round found the deadline passed and dropped the lease...
    {
        let mut s = l.lock();
        s.lease = None;
        s.deadline = None;
        s.deadline_wall = None;
    }
    // ...then the grant's keep-alive, sent before that, is answered.
    l.renew(lease).await.expect("answered");
    let p = l.permit();
    assert!(p.fenced, "no lease held: no valid permit (got {p:?})");
    let p = l.grant().await.expect("answered");
    assert!(p.fenced, "no lease held: a refusal (got {p:?})");
}
