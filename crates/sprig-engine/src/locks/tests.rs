//! Lock table unit tests.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use bytes::Bytes;

use super::*;

fn table() -> Arc<LockTable> {
    Arc::new(LockTable::default())
}

fn w() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn key(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn granted(a: &Acquire) -> bool {
    matches!(a, Acquire::Granted { .. })
}

#[test]
fn shared_coexist_exclusive_waits_then_is_granted_fifo() {
    let t = table();
    let k = key("k");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Shared,
        true,
        true
    )));
    assert!(granted(&t.acquire(
        2,
        &w(),
        &k,
        LockMode::Shared,
        true,
        true
    )));
    let Acquire::Wait(x3) = t.acquire(3, &w(), &k, LockMode::Exclusive, true, true) else {
        panic!("X must wait behind two S");
    };
    // A later S queues behind the waiting X.
    let Acquire::Wait(s4) = t.acquire(4, &w(), &k, LockMode::Shared, true, true) else {
        panic!("S must queue behind a waiting X");
    };
    let mut edges = t.waits_for();
    edges.sort_unstable();
    assert_eq!(edges, vec![(3, 1), (3, 2), (4, 3)]);
    t.release_all(1);
    t.release_all(2);
    assert_eq!(
        x3.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    t.release_all(3);
    assert_eq!(
        s4.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    t.release_all(4);
    assert_eq!(t.key_count(), 0);
}

#[test]
fn reentrant_and_upgrade() {
    let t = table();
    let k = key("k");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    assert!(matches!(
        t.acquire(1, &w(), &k, LockMode::Shared, true, true),
        Acquire::Granted { fresh: false, .. }
    ));
    let k2 = key("k2");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k2,
        LockMode::Shared,
        true,
        true
    )));
    assert!(matches!(
        t.acquire(1, &w(), &k2, LockMode::Exclusive, true, true),
        Acquire::Granted { fresh: true, .. }
    ));
    assert_eq!(t.mode_held(1, &k2), Some(LockMode::Exclusive));
    assert_eq!(t.held_by(1), 2);
}

#[test]
fn two_shared_holders_upgrading_deadlock() {
    let t = table();
    let k = key("k");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Shared,
        true,
        true
    )));
    assert!(granted(&t.acquire(
        2,
        &w(),
        &k,
        LockMode::Shared,
        true,
        true
    )));
    let Acquire::Wait(up1) = t.acquire(1, &w(), &k, LockMode::Exclusive, true, true) else {
        panic!("upgrade waits for the other S");
    };
    // 2's upgrade closes the cycle; equal weight: the requester is the victim.
    assert!(matches!(
        t.acquire(2, &w(), &k, LockMode::Exclusive, true, true),
        Acquire::Deadlock
    ));
    t.release_all(2);
    assert_eq!(
        up1.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    assert_eq!(t.mode_held(1, &k), Some(LockMode::Exclusive));
}

#[test]
fn would_wait_and_abandoned_waits_leave_nothing_behind() {
    let t = table();
    let k = key("k");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    assert!(matches!(
        t.acquire(2, &w(), &k, LockMode::Shared, false, true),
        Acquire::WouldWait
    ));
    let Acquire::Wait(h) = t.acquire(3, &w(), &k, LockMode::Shared, true, true) else {
        panic!("waits");
    };
    drop(h);
    assert!(t.waits_for().is_empty());
    assert!(granted(&t.acquire(
        4,
        &w(),
        &key("other"),
        LockMode::Shared,
        false,
        true
    )));
    t.release_all(1);
    t.release_all(4);
    assert_eq!(t.key_count(), 0);
}

// ----- gap locks ------------------------------------------------------------

fn at(s: &str) -> Pos {
    Pos::at(key(s))
}

fn after(s: &str) -> Pos {
    Pos::after(key(s))
}

fn x(t: &Arc<LockTable>, txn: TxnId, k: &str) -> Acquire {
    t.acquire(txn, &w(), &key(k), LockMode::Exclusive, true, true)
}

#[test]
fn gap_locks_are_shared_and_block_only_inserts() {
    let t = table();
    assert!(!t.has_gaps());
    assert_eq!(
        t.gap_acquire(1, &w(), &at("b"), &at("f"), false, true),
        GapAcquire::Granted
    );
    assert_eq!(
        t.gap_acquire(2, &w(), &at("a"), &at("d"), false, true),
        GapAcquire::Granted
    );
    assert!(t.has_gaps());
    // Record locks inside the gaps are free for anyone.
    assert!(granted(&x(&t, 3, "c")));
    // An insert of `c` waits for both gap holders; of `e`, for one.
    let Acquire::Wait(c3) = t.insert_intent(3, &w(), &key("c"), true, true) else {
        panic!("the insert waits");
    };
    assert!(c3.is_insert_intention());
    let mut edges = t.waits_for();
    edges.sort_unstable();
    assert_eq!(edges, vec![(3, 1), (3, 2)]);
    assert!(granted(&x(&t, 4, "e")));
    assert!(matches!(
        t.insert_intent(4, &w(), &key("e"), false, true),
        Acquire::WouldWait
    ));
    // Outside every gap: no wait. The bounds: `f` is outside, `a` inside.
    assert!(granted(&t.insert_intent(4, &w(), &key("f"), true, true)));
    assert!(matches!(
        t.insert_intent(4, &w(), &key("a"), false, true),
        Acquire::WouldWait
    ));
    // A holder's own gap never blocks it.
    assert!(granted(&t.insert_intent(1, &w(), &key("e"), true, true)));
    t.release_all(1);
    // Still covered by 2.
    assert_eq!(t.waits_for(), vec![(3, 2)]);
    t.release_all(2);
    assert_eq!(
        c3.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    assert!(granted(&t.insert_intent(3, &w(), &key("c"), true, true)));
    t.release_all(3);
    t.release_all(4);
    assert_eq!(t.key_count(), 0);
    assert_eq!(t.gap_count(), 0);
    assert!(!t.has_gaps());
}

#[test]
fn a_gap_stops_at_a_key_another_transaction_holds_exclusively() {
    let t = table();
    assert!(granted(&x(&t, 9, "c")));
    assert!(granted(&x(&t, 9, "e")));
    assert!(granted(&t.acquire(
        8,
        &w(),
        &key("b"),
        LockMode::Shared,
        true,
        true
    )));
    // Forward: up to the first such key. Shared locks don't stop it.
    assert_eq!(
        t.gap_acquire(1, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::StoppedAt(key("c"))
    );
    assert!(t.gap_covers(1, &key("b")));
    assert!(t.gap_covers(1, &key("bz")));
    assert!(!t.gap_covers(1, &key("c")));
    assert!(!t.gap_covers(1, &key("d")));
    // Backward: down to the last such key.
    assert_eq!(
        t.gap_acquire(2, &w(), &at("a"), &at("z"), true, true),
        GapAcquire::StoppedAt(key("e"))
    );
    assert!(t.gap_covers(2, &key("f")));
    assert!(!t.gap_covers(2, &key("e")));
    assert!(!t.gap_covers(2, &key("d")));
    // A reader that skips locked rows takes the whole stretch.
    assert_eq!(
        t.gap_acquire(3, &w(), &at("a"), &at("z"), false, false),
        GapAcquire::Granted
    );
    assert!(t.gap_covers(3, &key("c")));
    // The holder's own locks never stop its own gap.
    assert_eq!(
        t.gap_acquire(9, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::Granted
    );
    // The bounds: a key at the end bound is outside, one at the start is in.
    assert_eq!(
        t.gap_acquire(4, &w(), &at("c0"), &at("e"), false, true),
        GapAcquire::Granted
    );
    assert_eq!(
        t.gap_acquire(4, &w(), &at("e"), &at("f"), false, true),
        GapAcquire::StoppedAt(key("e"))
    );
    assert_eq!(
        t.gap_acquire(5, &w(), &after("e"), &at("f"), false, true),
        GapAcquire::Granted
    );
    assert_eq!(
        t.gap_acquire(5, &w(), &after("d"), &after("e"), false, true),
        GapAcquire::StoppedAt(key("e"))
    );
    for txn in [1, 2, 3, 4, 5, 8, 9] {
        t.release_all(txn);
    }
    assert_eq!(t.key_count() + t.gap_count(), 0);
}

#[test]
fn a_gap_passes_over_a_key_whose_holder_is_itself_waiting_to_insert_it() {
    let t = table();
    assert_eq!(
        t.gap_acquire(1, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::Granted
    );
    assert!(granted(&x(&t, 2, "m")));
    let Acquire::Wait(ins) = t.insert_intent(2, &w(), &key("m"), true, true) else {
        panic!("the insert waits for 1's gap");
    };
    // 3's read doesn't wait for 2, which has inserted nothing yet; 2 now
    // waits for both readers.
    assert_eq!(
        t.gap_acquire(3, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::Granted
    );
    let mut edges = t.waits_for();
    edges.sort_unstable();
    assert_eq!(edges, vec![(2, 1), (2, 3)]);
    t.release_all(1);
    t.release_all(3);
    assert_eq!(
        ins.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    // Its wait is over: the next reader stops at the key.
    assert_eq!(
        t.gap_acquire(4, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::StoppedAt(key("m"))
    );
    t.release_all(2);
    t.release_all(4);
    assert_eq!(t.key_count() + t.gap_count(), 0);
}

#[test]
fn two_gap_holders_that_both_insert_deadlock() {
    let t = table();
    for txn in [1, 2] {
        assert_eq!(
            t.gap_acquire(txn, &w(), &at("a"), &at("z"), false, true),
            GapAcquire::Granted
        );
    }
    assert!(granted(&x(&t, 1, "k1")));
    assert!(granted(&x(&t, 2, "k2")));
    let Acquire::Wait(first) = t.insert_intent(1, &w(), &key("k1"), true, true) else {
        panic!("1 waits for 2's gap");
    };
    // 2 holds as much as 1: the requester is the victim.
    assert!(matches!(
        t.insert_intent(2, &w(), &key("k2"), true, true),
        Acquire::Deadlock
    ));
    let report = t.latest_deadlock().expect("recorded");
    assert_eq!(report.victim, 2);
    assert_eq!(report.members.len(), 2);
    assert!(report.members.iter().all(|m| m.insert_intention));
    t.release_all(2);
    assert_eq!(
        first.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    t.release_all(1);
    assert_eq!(t.key_count() + t.gap_count(), 0);
    assert_eq!(t.stats.deadlocks.load(Ordering::Relaxed), 1);
}

#[test]
fn a_heavier_insert_waiter_makes_the_other_transaction_the_victim() {
    let t = table();
    let heavy = Arc::new(AtomicUsize::new(50));
    assert_eq!(
        t.gap_acquire(1, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::Granted
    );
    assert_eq!(
        t.gap_acquire(2, &heavy, &at("a"), &at("z"), false, true),
        GapAcquire::Granted
    );
    assert!(granted(&x(&t, 1, "k1")));
    assert!(granted(&t.acquire(
        2,
        &heavy,
        &key("k2"),
        LockMode::Exclusive,
        true,
        true
    )));
    let Acquire::Wait(light) = t.insert_intent(1, &w(), &key("k1"), true, true) else {
        panic!("1 waits");
    };
    // 2 has written 50 rows: 1, waiting, is cheaper to roll back. 2 goes
    // on waiting until 1's rollback drops its gap lock.
    let Acquire::Wait(heavy_wait) = t.insert_intent(2, &heavy, &key("k2"), true, true) else {
        panic!("2 waits for 1's gap");
    };
    assert_eq!(
        light.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Deadlock
    );
    assert_eq!(t.latest_deadlock().map(|r| r.victim), Some(1));
    t.release_all(1);
    assert_eq!(
        heavy_wait.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    t.release_all(2);
    assert_eq!(t.key_count() + t.gap_count(), 0);
}

#[test]
fn an_insert_wait_times_out_and_can_be_abandoned_or_interrupted() {
    let t = table();
    assert_eq!(
        t.gap_acquire(1, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::Granted
    );
    assert!(granted(&x(&t, 2, "m")));
    let Acquire::Wait(h) = t.insert_intent(2, &w(), &key("m"), true, true) else {
        panic!("waits");
    };
    assert_eq!(
        h.wait_blocking(Some(Duration::from_millis(20))),
        WaitOutcome::TimedOut
    );
    assert!(t.waits_for().is_empty());
    let Acquire::Wait(h) = t.insert_intent(2, &w(), &key("m"), true, true) else {
        panic!("waits");
    };
    drop(h);
    assert!(t.waits_for().is_empty());
    assert_eq!(t.gap_count(), 1);
    // Interrupts end record waits and insert waits alike.
    let Acquire::Wait(h) = t.insert_intent(2, &w(), &key("m"), true, true) else {
        panic!("waits");
    };
    assert!(t.interrupt(2, Interrupt::Kill));
    assert_eq!(
        h.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Interrupted(Interrupt::Kill)
    );
    let Acquire::Wait(h) = x(&t, 3, "m") else {
        panic!("waits for 2's lock");
    };
    assert!(t.interrupt(3, Interrupt::StatementTimeout));
    assert_eq!(
        h.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Interrupted(Interrupt::StatementTimeout)
    );
    assert!(t.waits_for().is_empty());
    // Nothing to interrupt.
    assert!(!t.interrupt(3, Interrupt::Kill));
    assert!(!t.interrupt(77, Interrupt::Kill));
    t.release_all(1);
    t.release_all(2);
    t.release_all(3);
    assert_eq!(t.key_count() + t.gap_count(), 0);
}

#[test]
fn an_insert_probe_takes_x_when_alone_and_the_duplicate_mode_when_not() {
    let t = table();
    let k = key("k");
    let (got, mode) = t.acquire_insert_probe(1, &w(), &k, LockMode::Shared, true, true);
    assert!(granted(&got));
    assert_eq!(mode, LockMode::Exclusive);
    // Someone is there: ask for the duplicate check's mode, and wait.
    let (got, mode) = t.acquire_insert_probe(2, &w(), &k, LockMode::Shared, true, true);
    assert_eq!(mode, LockMode::Shared);
    let Acquire::Wait(s2) = got else {
        panic!("waits for 1's X");
    };
    let (got, mode) = t.acquire_insert_probe(3, &w(), &k, LockMode::Exclusive, false, true);
    assert_eq!(mode, LockMode::Exclusive);
    assert!(matches!(got, Acquire::WouldWait));
    // 1 found the key present: it keeps a shared lock, which lets 2 in.
    t.downgrade(1, &k);
    assert_eq!(t.mode_held(1, &k), Some(LockMode::Shared));
    assert_eq!(
        s2.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    assert_eq!(t.mode_held(2, &k), Some(LockMode::Shared));
    // An upgrade says so.
    t.release_all(1);
    assert!(matches!(
        t.acquire(2, &w(), &k, LockMode::Exclusive, true, true),
        Acquire::Granted {
            fresh: true,
            upgrade: true
        }
    ));
    t.release_all(2);
    assert_eq!(t.key_count(), 0);
}

#[test]
fn prepare_keeps_only_exclusive_record_locks() {
    let t = table();
    assert!(granted(&x(&t, 1, "a")));
    assert!(granted(&t.acquire(
        1,
        &w(),
        &key("b"),
        LockMode::Shared,
        true,
        true
    )));
    assert_eq!(
        t.gap_acquire(1, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::Granted
    );
    let before = t.bytes_held_by(1);
    assert!(granted(&x(&t, 2, "m")));
    let Acquire::Wait(ins) = t.insert_intent(2, &w(), &key("m"), true, true) else {
        panic!("waits for 1's gap");
    };
    let Acquire::Wait(xb) = x(&t, 3, "b") else {
        panic!("waits for 1's S");
    };
    t.release_shared_and_gaps(1);
    assert_eq!(
        ins.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    assert_eq!(
        xb.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    assert_eq!(t.exclusive_keys(1), vec![key("a")]);
    assert_eq!(t.held_by(1), 1);
    assert!(t.gaps_held_by(1).is_empty());
    assert!(t.bytes_held_by(1) < before);
    assert!(!t.has_gaps());
    for txn in [1, 2, 3] {
        t.release_all(txn);
    }
    assert_eq!(t.key_count() + t.gap_count(), 0);
}

#[test]
fn gap_memory_is_charged_and_capped() {
    let t = Arc::new(LockTable::new(LockConfig {
        max_lock_bytes_per_txn: 400,
    }));
    // One growing interval costs one interval.
    for i in 0..50 {
        assert_eq!(
            t.gap_acquire(
                1,
                &w(),
                &at(&format!("k{i:02}")),
                &after(&format!("k{:02}", i + 1)),
                false,
                true
            ),
            GapAcquire::Granted
        );
    }
    assert_eq!(t.gaps_held_by(1).len(), 1);
    assert!(t.bytes_held_by(1) < 100);
    // Separate intervals add up to the cap.
    let mut full = false;
    for i in 0..50 {
        let k = format!("m{i:02}");
        if t.gap_acquire(2, &w(), &at(&k), &after(&k), false, true) == GapAcquire::TableFull {
            full = true;
            break;
        }
    }
    assert!(full);
    assert!(t.bytes_held_by(2) <= 400);
    t.release_all(1);
    t.release_all(2);
    assert_eq!(t.gap_count(), 0);
}

/// A key with the head every engine key has; `index` picks the index.
fn in_index(index: u16, tail: &str) -> Bytes {
    let mut v = Vec::new();
    crate::keys::KeyPrefix {
        tenant: 7,
        shard: 0,
        object: 1,
        kind: crate::keys::kind::PRIMARY,
        index,
    }
    .encode_into(&mut v);
    v.extend_from_slice(tail.as_bytes());
    Bytes::from(v)
}

#[test]
fn a_gap_in_one_index_blocks_no_other_index_and_a_wide_gap_blocks_all_it_spans() {
    let t = table();
    // Inside index 1.
    assert_eq!(
        t.gap_acquire(
            1,
            &w(),
            &Pos::at(in_index(1, "a")),
            &Pos::at(in_index(1, "z")),
            false,
            true
        ),
        GapAcquire::Granted
    );
    let blocked = |txn: TxnId, k: &Bytes| {
        assert!(granted(&t.acquire(
            txn,
            &w(),
            k,
            LockMode::Exclusive,
            true,
            true
        )));
        matches!(
            t.insert_intent(txn, &w(), k, false, true),
            Acquire::WouldWait
        )
    };
    assert!(blocked(5, &in_index(1, "m")));
    assert!(!blocked(5, &in_index(2, "m")));
    assert!(!blocked(5, &in_index(0, "m")));
    // From the middle of index 2 to the middle of index 4: indexes 2 (upper
    // part), 3 (all) and 4 (lower part).
    assert_eq!(
        t.gap_acquire(
            2,
            &w(),
            &Pos::at(in_index(2, "n")),
            &Pos::at(in_index(4, "n")),
            false,
            true
        ),
        GapAcquire::Granted
    );
    assert!(!blocked(6, &in_index(2, "b")));
    assert!(blocked(6, &in_index(2, "x")));
    assert!(blocked(6, &in_index(3, "anything")));
    assert!(blocked(6, &in_index(4, "b")));
    assert!(!blocked(6, &in_index(4, "x")));
    assert!(!blocked(6, &in_index(5, "b")));
    // Unbounded above.
    assert_eq!(
        t.gap_acquire(3, &w(), &Pos::at(in_index(9, "")), &Pos::End, false, true),
        GapAcquire::Granted
    );
    assert!(blocked(7, &in_index(9, "k")));
    assert!(blocked(7, &in_index(500, "k")));
    assert!(!blocked(7, &in_index(8, "k")));
    for txn in [1, 2, 3, 5, 6, 7] {
        t.release_all(txn);
    }
    assert_eq!(t.key_count() + t.gap_count(), 0);
    assert!(!t.has_gaps());
}

#[test]
fn a_million_row_locks_fit_the_default_lock_memory() {
    // One transaction writing a million rows of a table keyed by a BIGINT
    // (the key's head and eight bytes), each with its entries in four
    // secondary indexes (an INT and the key), stays under the default cap.
    let t = Arc::new(LockTable::new(LockConfig::default()));
    let w = w();
    for i in 0..1_000_000u64 {
        for ix in 0..5u16 {
            let mut k = in_index(ix, "").to_vec();
            if ix > 0 {
                k.extend_from_slice(&u32::try_from(i).unwrap().to_be_bytes());
            }
            k.extend_from_slice(&i.to_be_bytes());
            let k = Bytes::from(k);
            assert!(
                granted(&t.acquire(1, &w, &k, LockMode::Exclusive, false, false)),
                "row {i} index {ix} refused at {} bytes",
                t.bytes_held_by(1)
            );
        }
    }
    t.release_all(1);
}

#[test]
fn a_run_of_free_keys_is_locked_under_one_latch_and_stops_at_a_held_one() {
    let t = table();
    let (ka, kb, kc, kd) = (key("a"), key("b"), key("c"), key("d"));
    // Transaction 1 already holds S on b; transaction 2 holds X on c.
    assert!(granted(&t.acquire(
        1,
        &w(),
        &kb,
        LockMode::Shared,
        true,
        true
    )));
    assert!(granted(&x(&t, 2, "c")));
    let mut new = Vec::new();
    let got = t.acquire_run(1, &w(), [&ka, &kb, &kc, &kd], LockMode::Shared, &mut new);
    // a is new, b was held already, c stops the run: nothing queued, d untouched.
    assert_eq!(got, 2);
    assert_eq!(new, vec![true, false]);
    assert_eq!(t.mode_held(1, &ka), Some(LockMode::Shared));
    assert_eq!(t.mode_held(1, &kc), None);
    assert_eq!(t.mode_held(1, &kd), None);
    assert!(t.waits_for().is_empty());
    // A range read of transaction 3 stops at c, the only exclusively held key.
    assert_eq!(
        t.gap_acquire(3, &w(), &at("a"), &at("z"), false, true),
        GapAcquire::StoppedAt(kc.clone())
    );
    t.release_all(2);
    assert_eq!(
        t.gap_acquire(3, &w(), &at("c"), &at("z"), false, true),
        GapAcquire::Granted
    );
    let got = t.acquire_run(1, &w(), [&kc, &kd], LockMode::Shared, &mut new);
    assert_eq!(got, 2);
    // Memory: a run stops where the transaction's lock memory ends.
    let small = Arc::new(LockTable::new(LockConfig {
        max_lock_bytes_per_txn: 2 * (LOCK_OVERHEAD_BYTES + 1),
    }));
    let mut new = Vec::new();
    assert_eq!(
        small.acquire_run(9, &w(), [&ka, &kb, &kc], LockMode::Shared, &mut new),
        2
    );
    t.release_all(1);
    t.release_all(3);
    small.release_all(9);
    assert_eq!(t.key_count() + small.key_count(), 0);
    assert_eq!(t.gap_count(), 0);
}

// ----- deadlocks across nodes: edges, confirm, abort (SE43) -----------------------

fn clocked(ms: u64) -> (Arc<LockTable>, Arc<crate::txn::hlc::ManualClock>) {
    let clock = Arc::new(crate::txn::hlc::ManualClock::new(ms));
    let t = Arc::new(LockTable::with_clock(LockConfig::default(), clock.clone()));
    t.set_node(1);
    (t, clock)
}

fn remote(node: u64, id: TxnId, start_ms: u64) -> GlobalTxn {
    GlobalTxn {
        node,
        id,
        start: crate::keys::Ts::from_parts(start_ms, 0),
    }
}

fn waiting(a: Acquire) -> LockWait {
    match a {
        Acquire::Wait(w) => w,
        other => panic!("expected a wait, got {other:?}"),
    }
}

#[test]
fn no_edges_without_a_distributed_transaction() {
    let (t, clock) = clocked(1_000);
    let k = key("k");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    let _w2 = waiting(t.acquire(2, &w(), &k, LockMode::Exclusive, true, true));
    clock.set(2_000);
    assert!(!t.has_distributed());
    assert!(t.remote_edges(Duration::from_millis(50)).is_empty());
    // The local edge is still there for the local detector.
    assert_eq!(t.waits_for(), vec![(2, 1)]);
}

#[test]
fn a_proxys_wait_is_reported_after_the_minimum_age() {
    let (t, clock) = clocked(1_000);
    let k = key("k");
    // A local transaction holds k; a proxy for node 2's transaction 7
    // queues behind it.
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    let r = remote(2, 7, 900);
    t.mark_distributed(50, Some(r));
    let _p = waiting(t.acquire(50, &w(), &k, LockMode::Exclusive, true, true));
    assert!(t.has_distributed());
    clock.set(1_049);
    assert!(
        t.remote_edges(Duration::from_millis(50)).is_empty(),
        "too young"
    );
    clock.set(1_050);
    let e = t.remote_edges(Duration::from_millis(50));
    assert_eq!(e.len(), 1);
    assert_eq!(e[0].waiter, r);
    // The holder is named as this node's transaction 1, started when it
    // first came to the table.
    assert_eq!(e[0].holder, remote(1, 1, 1_000));
    assert_eq!(e[0].key, k);
    assert!(!e[0].insert);
    assert_eq!(e[0].since_ms, 1_000);
    assert!(t.confirm_wait(&r, &remote(1, 1, 1_000)));
    assert!(!t.confirm_wait(&r, &remote(1, 2, 1_000)));
    // The holder commits: the proxy is granted and no edge is left.
    t.release_all(1);
    assert!(t.remote_edges(Duration::ZERO).is_empty());
    assert!(!t.confirm_wait(&r, &remote(1, 1, 1_000)));
    // Releasing the proxy forgets it was distributed.
    t.release_all(50);
    assert!(!t.has_distributed());
}

#[test]
fn a_local_wait_for_a_proxy_is_reported_too() {
    let (t, clock) = clocked(5_000);
    let k = key("k");
    let r = remote(3, 4, 4_000);
    t.mark_distributed(60, Some(r));
    assert!(granted(&t.acquire(
        60,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    let _l = waiting(t.acquire(2, &w(), &k, LockMode::Shared, true, true));
    clock.set(5_100);
    let e = t.remote_edges(Duration::from_millis(50));
    assert_eq!(e.len(), 1);
    assert_eq!((e[0].waiter, e[0].holder), (remote(1, 2, 5_000), r));
}

#[test]
fn an_insert_waiting_for_a_proxys_gap_is_an_edge() {
    let (t, clock) = clocked(1_000);
    let r = remote(2, 9, 500);
    t.mark_distributed(70, Some(r));
    let lo = Pos::at(key("a"));
    let hi = Pos::at(key("z"));
    assert_eq!(
        t.gap_acquire(70, &w(), &lo, &hi, false, false),
        GapAcquire::Granted
    );
    let _i = waiting(t.insert_intent(3, &w(), &key("m"), true, true));
    clock.set(2_000);
    let e = t.remote_edges(Duration::from_millis(50));
    assert_eq!(e.len(), 1);
    assert!(e[0].insert);
    assert_eq!(e[0].holder, r);
}

#[test]
fn aborting_a_waiting_victim_ends_its_wait_with_a_deadlock() {
    let (t, _clock) = clocked(1_000);
    let k = key("k");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    let r = remote(2, 7, 900);
    t.mark_distributed(50, Some(r));
    let p = waiting(t.acquire(50, &w(), &k, LockMode::Exclusive, true, true));
    let behind = waiting(t.acquire(3, &w(), &k, LockMode::Shared, true, true));
    assert_eq!(t.abort_cross_node(&r), CrossAbort::WaitEnded);
    assert_eq!(
        p.wait_blocking(Some(Duration::from_millis(10))),
        WaitOutcome::Deadlock
    );
    assert_eq!(t.stats.cross_node_deadlocks.load(Ordering::Relaxed), 1);
    // A second abort for the same victim finds no wait.
    assert_eq!(t.abort_cross_node(&r), CrossAbort::NotHere);
    // The holder's commit grants the reader that was behind the victim.
    t.release_all(1);
    assert_eq!(
        behind.wait_blocking(Some(Duration::from_millis(10))),
        WaitOutcome::Granted
    );
}

#[test]
fn aborting_a_victim_coordinated_here_dooms_it_with_a_deadlock() {
    let (t, _clock) = clocked(1_000);
    let k = key("k");
    assert!(granted(&t.acquire(
        5,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    // Transaction 5 waits on another node (not here): marked distributed.
    t.mark_distributed(5, None);
    let me = t.global(5);
    assert_eq!(me, remote(1, 5, 1_000));
    assert_eq!(t.abort_cross_node(&me), CrossAbort::Doomed);
    assert_eq!(t.doom_of(5), Some(Doom::Deadlock));
    assert!(t.is_doomed(5));
    // Its rollback clears the doom and the distributed mark.
    t.release_all(5);
    assert_eq!(t.doom_of(5), None);
    assert!(!t.has_distributed());
    // A transaction of another node with no proxy here: nothing to do.
    assert_eq!(
        t.abort_cross_node(&remote(9, 5, 1_000)),
        CrossAbort::NotHere
    );
}

#[test]
fn a_leader_change_dooms_with_its_own_reason() {
    let (t, _clock) = clocked(1_000);
    let k = key("k");
    assert!(granted(&t.acquire(
        5,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    let doomed = t.doom_range(&crate::keys::KeyRange {
        start: b"a".to_vec(),
        end: Some(b"z".to_vec()),
    });
    assert_eq!(doomed, vec![5]);
    assert_eq!(t.doom_of(5), Some(Doom::LeaderChange));
}

#[test]
fn spanning_units_is_read_from_the_locks_held() {
    let t = table();
    // A key's unit is its first byte here.
    let unit = |k: &[u8]| u64::from(k.first().copied().unwrap_or(0));
    assert!(granted(&t.acquire(
        1,
        &w(),
        &key("a1"),
        LockMode::Exclusive,
        true,
        true
    )));
    assert!(granted(&t.acquire(
        1,
        &w(),
        &key("a2"),
        LockMode::Shared,
        true,
        true
    )));
    assert!(!t.spans_units(1, b"a9", unit));
    assert!(t.spans_units(1, b"b9", unit));
    // A transaction with a part on another node spans units.
    t.mark_distributed(2, None);
    assert!(t.spans_units(2, b"a9", unit));
    // One that holds nothing doesn't.
    assert!(!t.spans_units(3, b"a9", unit));
}

#[test]
fn a_coordinator_marked_before_its_first_lock_keeps_its_identity() {
    let (t, clock) = clocked(1_000);
    // Marked distributed (a part on another node) before any lock here.
    t.mark_distributed(8, None);
    let before = t.global(8);
    assert_eq!(before, remote(1, 8, 1_000));
    clock.set(1_500);
    assert!(granted(&t.acquire(
        8,
        &w(),
        &key("k"),
        LockMode::Exclusive,
        true,
        true
    )));
    // Its first lock comes later; its identity doesn't change.
    assert_eq!(t.global(8), before);
    // Marking it again changes nothing.
    t.mark_distributed(8, None);
    assert_eq!(t.global(8), before);
    t.release_all(8);
    assert!(!t.has_distributed());
}

#[test]
fn local_waits_are_reported_too_once_a_transaction_is_distributed() {
    let (t, clock) = clocked(1_000);
    // A local chain: 3 waits for 2 (both never left this node), and 2 waits
    // for a proxy of node 2's transaction 7. A cycle across nodes through
    // 3 and 2 needs the 3 -> 2 link as well.
    let r = remote(2, 7, 500);
    t.mark_distributed(50, Some(r));
    assert!(granted(&t.acquire(
        50,
        &w(),
        &key("a"),
        LockMode::Exclusive,
        true,
        true
    )));
    assert!(granted(&t.acquire(
        2,
        &w(),
        &key("b"),
        LockMode::Exclusive,
        true,
        true
    )));
    let _w2 = waiting(t.acquire(2, &w(), &key("a"), LockMode::Exclusive, true, true));
    let _w3 = waiting(t.acquire(3, &w(), &key("b"), LockMode::Exclusive, true, true));
    clock.set(2_000);
    let mut e: Vec<(GlobalTxn, GlobalTxn)> = t
        .remote_edges(Duration::from_millis(50))
        .into_iter()
        .map(|e| (e.waiter, e.holder))
        .collect();
    e.sort_by_key(|(w, _)| w.id);
    assert_eq!(
        e,
        vec![
            (remote(1, 2, 1_000), r),
            (remote(1, 3, 1_000), remote(1, 2, 1_000)),
        ]
    );
}

/// SE1571: each tenant's latest deadlock is kept apart (the tenant of the
/// key its first member waited for), so one tenant's status never shows
/// another's.
#[test]
fn each_tenant_keeps_its_own_latest_deadlock() {
    let t = table();
    let tk = |tenant: u64, k: &str| {
        let mut b = tenant.to_be_bytes().to_vec();
        b.extend_from_slice(k.as_bytes());
        Bytes::from(b)
    };
    let xk = |txn, k: &Bytes| t.acquire(txn, &w(), k, LockMode::Exclusive, true, true);
    let (a1, a2) = (tk(7, "a"), tk(7, "b"));
    assert!(granted(&xk(1, &a1)));
    assert!(granted(&xk(2, &a2)));
    let Acquire::Wait(first) = xk(1, &a2) else {
        panic!("1 waits for 2");
    };
    assert!(matches!(xk(2, &a1), Acquire::Deadlock));
    assert_eq!(t.latest_deadlock_of(7).map(|r| r.victim), Some(2));
    assert!(t.latest_deadlock_of(8).is_none());
    assert_eq!(t.latest_deadlock().and_then(|r| r.tenant()), Some(7));
    t.release_all(2);
    assert_eq!(
        first.wait_blocking(Some(Duration::from_secs(1))),
        WaitOutcome::Granted
    );
    t.release_all(1);
}

#[test]
fn proxies_of_one_transaction_on_two_units_close_a_local_cycle() {
    // SE2032: node 1 leads two shard units. Remote transaction r1 (node 2)
    // has a proxy per unit (50 holds a, 51 waits for b); remote r2 (node 3)
    // too (60 holds b, 61 asks for a). Through r1's and r2's proxies that
    // is a cycle, all in this table: the local detector breaks it when its
    // last wait queues, as the detector across nodes leaves it alone.
    let (t, _clock) = clocked(1_000);
    let (a, b) = (key("a"), key("b"));
    let (r1, r2) = (remote(2, 7, 900), remote(3, 8, 950));
    for (x, r) in [(50, r1), (51, r1), (60, r2), (61, r2)] {
        t.mark_distributed(x, Some(r));
    }
    assert!(granted(&t.acquire(
        50,
        &w(),
        &a,
        LockMode::Exclusive,
        true,
        true
    )));
    assert!(granted(&t.acquire(
        60,
        &w(),
        &b,
        LockMode::Exclusive,
        true,
        true
    )));
    let _w51 = waiting(t.acquire(51, &w(), &b, LockMode::Exclusive, true, true));
    let r = t.acquire(61, &w(), &a, LockMode::Exclusive, true, true);
    assert!(
        matches!(r, Acquire::Deadlock),
        "the cycle through two proxies of each transaction was not seen: {r:?}"
    );
}

#[test]
fn the_detector_across_nodes_finds_the_proxy_that_waits() {
    // SE2032: r has six proxies here (one per unit it locks); only the
    // last waits. The detector's confirmation and abort name r: they must
    // reach the waiting proxy, whichever is found first.
    let (t, _clock) = clocked(2_000);
    let r = remote(2, 9, 1_500);
    for x in 50..=55 {
        t.mark_distributed(x, Some(r));
    }
    for x in 50..55u64 {
        let k = key(&format!("held{x}"));
        assert!(granted(&t.acquire(
            x,
            &w(),
            &k,
            LockMode::Exclusive,
            true,
            true
        )));
    }
    let k = key("k");
    assert!(granted(&t.acquire(
        1,
        &w(),
        &k,
        LockMode::Exclusive,
        true,
        true
    )));
    let _w = waiting(t.acquire(55, &w(), &k, LockMode::Exclusive, true, true));
    let holder = t.global(1);
    assert!(t.confirm_wait(&r, &holder), "the waiting proxy's wait");
    assert!(matches!(t.abort_cross_node(&r), CrossAbort::WaitEnded));
    assert!(!t.confirm_wait(&r, &holder), "the wait ended");
}

/// `n` keys that land in stripe `si`.
fn keys_in(si: usize, n: usize) -> Vec<Bytes> {
    (0..)
        .map(|i| Bytes::from(format!("s{si}-{i}/x")))
        .filter(|k| stripe_of(k) == si)
        .take(n)
        .collect()
}

/// SE2403: a transaction's locks go back all at once. A NOWAIT request
/// that is granted one of a finished transaction's keys never meets that
/// transaction on another of its keys (with the release a stripe at a
/// time it did, while the stripes between the two were freed, and callers
/// that take a NOWAIT conflict as a hard error failed for nothing).
#[test]
fn a_nowait_request_sees_a_release_whole() {
    let first = keys_in(0, 1).remove(0);
    let last = keys_in(STRIPES - 1, 1).remove(0);
    let middle = keys_in(STRIPES / 2, 2_000);
    let mut refused = 0;
    for _ in 0..50 {
        let t = table();
        let (holder, other) = (1, 2);
        let hw = w();
        for k in std::iter::once(&first)
            .chain(&middle)
            .chain(std::iter::once(&last))
        {
            assert!(granted(&t.acquire(
                holder,
                &hw,
                k,
                LockMode::Exclusive,
                false,
                true
            )));
        }
        let t2 = Arc::clone(&t);
        let release = std::thread::spawn(move || t2.release_all(holder));
        // The first key until it is granted (the holder let it go), then
        // the last one, without waiting.
        let ow = w();
        loop {
            let a = t.acquire(other, &ow, &first, LockMode::Exclusive, false, true);
            if granted(&a) {
                break;
            }
            assert!(matches!(a, Acquire::WouldWait), "{a:?}");
            std::hint::spin_loop();
        }
        if !granted(&t.acquire(other, &ow, &last, LockMode::Exclusive, false, true)) {
            refused += 1;
        }
        release
            .join()
            .unwrap_or_else(|_| panic!("the release panicked"));
        t.release_all(other);
    }
    assert_eq!(
        refused, 0,
        "a NOWAIT request met a released transaction on its last key"
    );
}
