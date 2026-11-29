//! The policy over a simulated clock: which columns get a graph, the
//! dampers, the verdict and the watch.

#![allow(clippy::many_single_char_names)]

use sprig_advisor::autoindex::settings::AutoIndexSettings;

use super::*;

fn settings() -> Settings {
    let auto = AutoIndexSettings::read(
        |k| k.default,
        |k| match k.key {
            "auto_index.max_new_per_day" => 2,
            _ => k.default,
        },
        |k| k.default,
        |k| k.default.to_string(),
    );
    Settings {
        auto,
        min_recall: 0.95,
        min_rows: 1000,
        default_m: 16,
    }
}

fn seen(fp: u64, runs: u64, p95: f64) -> Seen {
    Seen {
        fp,
        db: "shop".into(),
        table: "product".into(),
        column: "emb".into(),
        metric: VecMetric::Cosine,
        k: 10,
        figures: Figures {
            runs,
            p95_ms: p95,
            mean_ms: p95 * 0.8,
        },
    }
}

const COL: Column = Column {
    vectors: 50_000,
    dims: 384,
    indexed: false,
};

fn decide_at<'a>(
    now_us: u64,
    s: &'a Settings,
    records: &'a [GraphRecord],
    cooled_us: Option<u64>,
) -> Decide<'a> {
    Decide {
        now_us,
        s,
        records,
        cooled_us,
        column: Some(COL),
        node_free: 1 << 30,
    }
}

const T: &str = "shop.product.emb/cosine";

#[test]
fn a_slow_repeated_exact_scan_gets_a_graph() {
    let s = settings();
    let a = seen(1, 40, 300.0);
    let b = seen(2, 30, 120.0);
    let both = [a.clone(), b.clone()];
    let groups = group(&both);
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].0, T);
    let c = decide(T, &groups[0].1, &decide_at(DAY_US, &s, &[], None))
        .unwrap_or_else(|e| panic!("{e:?}"));
    let r = c.record;
    assert_eq!(r.name, name_of(T));
    assert!(r.name.starts_with("sprig_auto_v") && r.name.len() == "sprig_auto_v".len() + 8);
    assert_eq!((r.state, r.k, r.ef, r.m), (State::Building, 10, 128, 16));
    assert_eq!(r.serves, vec![1, 2]);
    assert_eq!(r.baseline.runs, 70);
    assert!((r.baseline.p95_ms - 300.0).abs() < 1e-9);
    // 50,000 x 384: ~105 MB held today; as a disk graph ~20 MB resident.
    assert!(
        (95_000_000..=115_000_000).contains(&r.est_bytes),
        "{}",
        r.est_bytes
    );
    assert!(r.est_disk_bytes > 0 && r.disk_first.0 > r.disk_first.1);
    assert!(r.disk_first.1 < r.est_bytes / 4);
    assert_eq!(r.node_free_bytes, 1 << 30);
    // One pattern alone is too rare.
    assert_eq!(
        decide(T, &[&a], &decide_at(DAY_US, &s, &[], None)),
        Err(Skip::Slow)
    );
    // Fast ones don't qualify.
    let fast = seen(3, 500, 20.0);
    assert_eq!(
        decide(T, &[&fast], &decide_at(DAY_US, &s, &[], None)),
        Err(Skip::Slow)
    );
}

#[test]
fn the_dampers_hold_it_back() {
    let s = settings();
    let p = seen(1, 100, 300.0);
    let ps = [&p];
    let now = 30 * DAY_US;
    let mut d = decide_at(now, &s, &[], None);
    d.column = Some(Column {
        vectors: 999,
        ..COL
    });
    assert_eq!(decide(T, &ps, &d), Err(Skip::Small(999)));
    d.column = Some(Column {
        indexed: true,
        ..COL
    });
    assert_eq!(decide(T, &ps, &d), Err(Skip::Indexed));
    d.column = None;
    assert_eq!(decide(T, &ps, &d), Err(Skip::NoTable));
    // A graph larger than the node's free index memory is still proposed
    // (Kiran: index memory follows the node's load).
    let d = Decide {
        node_free: 10 << 20,
        ..decide_at(now, &s, &[], None)
    };
    let big = decide(T, &ps, &d)
        .unwrap_or_else(|e| panic!("{e:?}"))
        .record;
    assert!(big.est_bytes > big.node_free_bytes);
    let d = decide_at(now, &s, &[], Some(now - HOUR_US));
    assert_eq!(decide(T, &ps, &d), Err(Skip::Cooling));
    let d = decide_at(now, &s, &[], Some(now - 25 * HOUR_US));
    assert!(decide(T, &ps, &d).is_ok());
    // A live graph of the target, or one dropped within 14 days.
    let mut r = decide(T, &ps, &decide_at(now, &s, &[], None))
        .unwrap_or_else(|e| panic!("{e:?}"))
        .record;
    let live = [r.clone()];
    assert_eq!(
        decide(T, &ps, &decide_at(now, &s, &live, None)),
        Err(Skip::Live)
    );
    r.enter(State::Dropped, now - 13 * DAY_US, "unused");
    r.created_us = now - 20 * DAY_US;
    let dropped = [r.clone()];
    assert_eq!(
        decide(T, &ps, &decide_at(now, &s, &dropped, None)),
        Err(Skip::Blocked)
    );
    let later = now + 2 * DAY_US;
    assert!(decide(T, &ps, &decide_at(later, &s, &dropped, None)).is_ok());
    // Two new graphs a day at most (other targets).
    let mut a = r.clone();
    a.db = "x".into();
    a.enter(State::Serving, now - HOUR_US, "");
    a.created_us = now - HOUR_US;
    let mut b = a.clone();
    b.db = "y".into();
    let two = [a, b];
    assert_eq!(
        decide(T, &ps, &decide_at(now, &s, &two, None)),
        Err(Skip::Budget)
    );
}

fn built(ef: u64) -> GraphRecord {
    let s = settings();
    let p = seen(1, 100, 300.0);
    let mut r = decide(T, &[&p], &decide_at(DAY_US, &s, &[], None))
        .unwrap_or_else(|e| panic!("{e:?}"))
        .record;
    r.ef = ef;
    r
}

#[test]
fn validation_accepts_the_smallest_ef_with_enough_recall_and_gain() {
    let s = settings();
    let r = built(128);
    let m = |ef: usize, recall: f64| Measured {
        ef,
        recall,
        samples: 20,
        walk_p95_ms: 1.5,
    };
    assert_eq!(verdict(&r, &[], &s), Verdict::Wait);
    assert_eq!(
        verdict(
            &r,
            &[Measured {
                samples: 3,
                ..m(128, 1.0)
            }],
            &s
        ),
        Verdict::Wait
    );
    match verdict(&r, &[m(128, 0.9), m(256, 0.97), m(512, 0.99)], &s) {
        Verdict::Accept {
            ef,
            recall,
            est_p95_ms,
        } => {
            assert_eq!(ef, 256);
            assert!((recall - 0.97).abs() < 1e-9);
            // 1.5 ms walk + 256 of 50,000 rows at the scan's 300 ms.
            assert!((est_p95_ms - (1.5 + 300.0 * 256.0 / 50_000.0)).abs() < 1e-9);
        }
        v => panic!("{v:?}"),
    }
    assert!(matches!(
        verdict(&r, &[m(128, 0.5), m(1024, 0.8)], &s),
        Verdict::Reject(why) if why.contains("0.800")
    ));
    // A walk as slow as the scan gains nothing.
    let slow = Measured {
        walk_p95_ms: 290.0,
        ..m(128, 1.0)
    };
    assert!(
        matches!(verdict(&r, &[slow], &s), Verdict::Reject(why) if why.contains("min_improvement_pct"))
    );
}

#[test]
fn the_watch_widens_the_walk_then_rebuilds_then_drops() {
    let s = settings();
    let mut r = built(128);
    r.enter(State::Serving, DAY_US, "");
    let now = 2 * DAY_US;
    assert_eq!(watch(&r, None, now, &s), Watch::Keep);
    // Too few samples: no figure yet.
    r.recall_sum = 0.5 * 10.0;
    r.recall_n = 10;
    assert_eq!(watch(&r, None, now, &s), Watch::Keep);
    r.recall_sum = 0.9 * 40.0;
    r.recall_n = 40;
    assert_eq!(watch(&r, None, now, &s), Watch::RaiseEf(256));
    r.ef = 1024;
    assert_eq!(watch(&r, None, now, &s), Watch::Rebuild(32));
    r.m = 64;
    assert!(matches!(watch(&r, None, now, &s), Watch::Drop(why) if why.starts_with("recall")));
    // Good recall.
    r.recall_sum = 0.99 * 40.0;
    assert_eq!(watch(&r, None, now, &s), Watch::Keep);
}

#[test]
fn after_observation_unused_and_no_gain_graphs_go() {
    let s = settings();
    let mut r = built(128);
    r.enter(State::Serving, DAY_US, "");
    let end = DAY_US + 7 * DAY_US;
    // Never read in its seven days.
    assert_eq!(watch(&r, None, end, &s), Watch::Drop("unused".into()));
    r.last_read_us = Some(end - HOUR_US);
    let good = Figures {
        runs: 100,
        p95_ms: 5.0,
        mean_ms: 3.0,
    };
    assert_eq!(watch(&r, Some(good), end, &s), Watch::Keep);
    let bad = Figures {
        runs: 100,
        p95_ms: 250.0,
        mean_ms: 200.0,
    };
    assert!(
        matches!(watch(&r, Some(bad), end, &s), Watch::Drop(why) if why.starts_with("no_gain"))
    );
    // Too few runs to judge.
    let few = Figures { runs: 3, ..bad };
    assert_eq!(watch(&r, Some(few), end, &s), Watch::Keep);
    // Read last eight days ago: unused.
    r.last_read_us = Some(end + DAY_US - 8 * DAY_US);
    assert_eq!(
        watch(&r, Some(good), end + DAY_US, &s),
        Watch::Drop("unused".into())
    );
}

#[test]
fn records_round_trip_and_old_ones_read() {
    let r = built(128);
    let j = serde_json::to_vec(&r).unwrap_or_else(|e| panic!("{e}"));
    let back: GraphRecord = serde_json::from_slice(&j).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(back, r);
    assert_eq!(back.metric(), VecMetric::Cosine);
    assert_eq!(back.table_key(), "shop.product");
    assert_eq!(planner_ef(10), 128);
    assert_eq!(planner_ef(100), 200);
    assert_eq!(metric_of("euclidean"), VecMetric::Euclidean);
}
