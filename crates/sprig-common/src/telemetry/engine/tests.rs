use std::time::Duration;

use super::*;

fn busy(d: Duration) {
    let until = Instant::now() + d;
    while Instant::now() < until {
        std::hint::spin_loop();
    }
}

#[test]
fn a_call_inside_another_counts_once() {
    let clock = EngineClock::new();
    let started = Instant::now();
    sync_scope(Arc::clone(&clock), || {
        let _outer = call();
        busy(Duration::from_millis(10));
        {
            let _inner = call();
            busy(Duration::from_millis(5));
        }
    });
    let wall = started.elapsed();
    let t = clock.elapsed();
    assert!(t >= Duration::from_millis(15), "{t:?}");
    // Counted twice, it would be the wall time plus the inner call's.
    assert!(t <= wall, "{t:?} of {wall:?}");
}

#[test]
fn outside_a_scope_nothing_is_timed() {
    let c = call();
    assert!(c.clock.is_none());
    drop(c);
}

#[test]
fn time_outside_calls_is_not_counted() {
    let clock = EngineClock::new();
    let started = Instant::now();
    sync_scope(Arc::clone(&clock), || {
        busy(Duration::from_millis(10));
        {
            let _c = call();
            busy(Duration::from_millis(2));
        }
        busy(Duration::from_millis(10));
    });
    let wall = started.elapsed();
    let t = clock.elapsed();
    assert!(t >= Duration::from_millis(2), "{t:?}");
    // The 20 ms spent outside the call are not the engine's.
    assert!(t + Duration::from_millis(20) <= wall, "{t:?} of {wall:?}");
}

#[tokio::test]
async fn a_call_held_across_an_await_counts_the_wait() {
    let clock = EngineClock::new();
    scope(Arc::clone(&clock), async {
        let _c = call();
        tokio::time::sleep(Duration::from_millis(20)).await;
    })
    .await;
    assert!(
        clock.elapsed() >= Duration::from_millis(20),
        "{:?}",
        clock.elapsed()
    );
}

#[tokio::test]
async fn calls_running_together_count_their_union() {
    let clock = EngineClock::new();
    let started = Instant::now();
    scope(Arc::clone(&clock), async {
        let a = async {
            let _c = call();
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let b = async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let _c = call();
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        tokio::join!(a, b);
    })
    .await;
    // a: 0-20 ms, b: 10-30 ms: together at least 30 ms, and never more
    // than the wall time (the sum, 40 ms, would be).
    let wall = started.elapsed();
    let t = clock.elapsed();
    assert!(t >= Duration::from_millis(30), "{t:?}");
    assert!(t <= wall, "{t:?} of {wall:?}");
}

#[test]
fn block_in_place_keeps_the_clock() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let clock = EngineClock::new();
    rt.block_on(scope(Arc::clone(&clock), async {
        tokio::task::block_in_place(|| {
            let _c = call();
            busy(Duration::from_millis(5));
        });
    }));
    assert!(
        clock.elapsed() >= Duration::from_millis(5),
        "{:?}",
        clock.elapsed()
    );
}
