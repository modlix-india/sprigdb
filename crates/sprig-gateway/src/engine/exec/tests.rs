//! How a `SELECT ... LIMIT` over a range split across shards sizes its
//! batches (SE2242, [`super::part_want`]), on a model of the batches of
//! `Txn::scan_placed_filtered`: the parts read here go first, each part
//! returns up to the batch's limit of rows (a leader elsewhere reads on
//! past the rows its filter leaves out), and the earliest last row of a
//! part that reached the limit cuts the batch.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::many_single_char_names
)]

use super::{SCAN_BATCH, part_want};

/// One part of a split range: its rows' keys in order and whether each
/// passes the statement's filter; `here` when this node reads it.
struct Part {
    here: bool,
    rows: Vec<(u64, bool)>,
}

/// One page's reads.
#[derive(Debug, Default)]
struct Page {
    /// Batches read.
    rounds: usize,
    /// Rows read on the leaders elsewhere.
    leaders: u64,
    /// Rows of the parts led elsewhere from the page's first key to the
    /// last row it looked at: what a page reads at best.
    theirs: u64,
}

type Policy = fn(u64, u64, u64, u64, usize) -> usize;

/// The sizing before this fix: a share of the rows still needed, and with
/// a filter (a key range's bounds are one) at least twice the last batch.
fn doubling(need: u64, parts: u64, _read: u64, _kept: u64, last: usize) -> usize {
    let share = usize::try_from(need.div_ceil(parts)).unwrap_or(SCAN_BATCH);
    share.saturating_add(2).max(last * 2).clamp(8, SCAN_BATCH)
}

/// `visit`'s loop over `parts` from key `from` for `limit` rows that pass.
fn page(parts: &[Part], from: u64, limit: u64, want_of: Policy) -> Page {
    let n = parts.len() as u64;
    let mut order: Vec<&Part> = parts.iter().collect();
    order.sort_by_key(|p| !p.here);
    let (mut lo, mut kept, mut read, mut want) = (from, 0u64, 0u64, 0usize);
    let mut pg = Page::default();
    let mut last_seen = from;
    'batches: loop {
        pg.rounds += 1;
        want = want_of(limit - kept, n, read, kept, want);
        let mut cut: Option<u64> = None;
        let mut batch: Vec<(u64, bool)> = Vec::new();
        let mut left_out = 0u64;
        for p in &order {
            let (mut got, mut last, mut reached) = (0usize, 0u64, false);
            for &(k, pass) in p.rows.iter().filter(|(k, _)| *k >= lo) {
                if cut.is_some_and(|c| k > c) {
                    break;
                }
                if !p.here {
                    pg.leaders += 1;
                }
                if p.here || pass {
                    batch.push((k, pass));
                    got += 1;
                    last = k;
                    if got >= want {
                        reached = true;
                        break;
                    }
                } else {
                    left_out += 1;
                }
            }
            if reached && cut.is_none_or(|c| last < c) {
                cut = Some(last);
            }
        }
        if let Some(c) = cut {
            batch.retain(|(k, _)| *k <= c);
        }
        batch.sort_unstable();
        read += batch.len() as u64 + left_out;
        let full = batch.len() >= want;
        for &(k, pass) in &batch {
            last_seen = k;
            if pass {
                kept += 1;
                if kept >= limit {
                    break 'batches;
                }
            }
        }
        match batch.last() {
            Some(&(k, _)) if full => lo = k + 1,
            _ => break,
        }
    }
    pg.theirs = parts
        .iter()
        .filter(|p| !p.here)
        .map(|p| {
            p.rows
                .iter()
                .filter(|(k, _)| (from..=last_seen).contains(k))
                .count() as u64
        })
        .sum();
    pg
}

/// `rows` keys over `n` parts (the first `here` read on this node), each
/// row's part from a fixed pseudo-random sequence (a hash split's spread),
/// or round robin; `pass(part, key)` is the filter.
fn split(
    n: usize,
    here: usize,
    rows: u64,
    random: bool,
    pass: &dyn Fn(usize, u64) -> bool,
) -> Vec<Part> {
    let mut parts: Vec<Part> = (0..n)
        .map(|i| Part {
            here: i < here,
            rows: Vec::new(),
        })
        .collect();
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    for k in 0..rows {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let i = if random {
            (x % n as u64) as usize
        } else {
            (k % n as u64) as usize
        };
        parts[i].rows.push((k, pass(i, k)));
    }
    parts
}

/// `count` keyset pages of `limit` rows over the parts, as `pd_4` reads
/// them (`WHERE id > ? ORDER BY id LIMIT ?`): the leaders' rows read over
/// the rows of their parts the pages covered, and the most batches a page
/// took.
fn pages(parts: &[Part], limit: u64, count: usize, want_of: Policy) -> (f64, usize) {
    let (mut leaders, mut theirs, mut rounds, mut from) = (0u64, 0u64, 0usize, 0u64);
    let span = parts.iter().map(|p| p.rows.len() as u64).sum::<u64>() / (count as u64 + 1);
    for _ in 0..count {
        let pg = page(parts, from, limit, want_of);
        leaders += pg.leaders;
        theirs += pg.theirs;
        rounds = rounds.max(pg.rounds);
        from += span;
    }
    (leaders as f64 / theirs.max(1) as f64, rounds)
}

#[test]
fn a_split_page_reads_each_remote_row_about_once() {
    // A key range's bounds stay in the filter: every row passes it. Four
    // shards, one led here (pd_4's spread leaders).
    let parts = split(4, 1, 60_000, true, &|_, _| true);
    for limit in [1000, 100] {
        let (ratio, rounds) = pages(&parts, limit, 50, part_want);
        assert!(
            ratio <= 1.3,
            "LIMIT {limit}: leaders read {ratio:.3}x their rows"
        );
        assert!(rounds <= 3, "LIMIT {limit}: a page took {rounds} batches");
    }
    // The old sizing read a second whole batch on every leader (live pd_4
    // 1.89-1.91x for LIMIT 1000): this model shows it too.
    let (old, _) = pages(&parts, 1000, 50, doubling);
    assert!(
        old > 1.6,
        "the model lost the old sizing's second batch: {old:.3}x"
    );
    // Every shard led elsewhere.
    let parts = split(4, 0, 60_000, true, &|_, _| true);
    let (ratio, _) = pages(&parts, 1000, 50, part_want);
    assert!(
        ratio <= 1.3,
        "no part here: leaders read {ratio:.3}x their rows"
    );
}

#[test]
fn a_part_that_passes_nothing_doesnt_stall_a_page() {
    // Two parts in turn; one passes no row, the other every row: the
    // pooled rate (one half) still finishes a page in two batches, never
    // in a run of small ones, whichever side passes nothing.
    for here_passes in [false, true] {
        let parts = split(2, 1, 20_000, false, &|i, _| (i == 0) == here_passes);
        for from in (0..15_000).step_by(1_000) {
            let pg = page(&parts, from, 100, part_want);
            assert!(
                pg.rounds <= 2,
                "here passes {here_passes}, from {from}: {pg:?}"
            );
        }
    }
    // Four shards spread at random, one passing nothing (here, or led
    // elsewhere): at most three batches a page, leaders reading about once.
    for none in [0, 2] {
        let parts = split(4, 1, 60_000, true, &|i, _| i != none);
        for limit in [1000, 100] {
            let (ratio, rounds) = pages(&parts, limit, 50, part_want);
            assert!(
                rounds <= 3,
                "part {none} passes none, LIMIT {limit}: {rounds} batches"
            );
            assert!(
                ratio <= 1.3,
                "part {none} passes none, LIMIT {limit}: {ratio:.3}x"
            );
        }
    }
    // A filter passing one row in ten everywhere.
    let parts = split(4, 1, 60_000, true, &|_, k| k % 10 == 3);
    let (ratio, rounds) = pages(&parts, 100, 40, part_want);
    assert!(
        ratio <= 1.3 && rounds <= 3,
        "one in ten: {ratio:.3}x, {rounds} batches"
    );
}

#[test]
fn batch_sizes_stay_within_their_clamps() {
    // The first batch: a share and its margin.
    assert_eq!(part_want(400, 4, 0, 0, 0), 100 + 10 + 2);
    assert_eq!(part_want(1000, 4, 0, 0, 0), SCAN_BATCH);
    assert_eq!(part_want(100, 4, 0, 0, 0), 25 + 5 + 2);
    assert_eq!(part_want(1, 4, 0, 0, 0), 8);
    assert_eq!(part_want(0, 4, 10, 10, 64), 8);
    assert_eq!(part_want(u64::MAX, 4, 0, 0, 0), SCAN_BATCH);
    assert_eq!(part_want(u64::MAX, 4, u64::MAX, 1, 8), SCAN_BATCH);
    // At the rate seen: 40 more at one in two over four parts.
    assert_eq!(part_want(40, 4, 200, 100, 64), 20 + 3 * 4 + 2);
    // Nothing passed yet: doubling, up to a whole batch.
    let mut w = 8;
    for _ in 0..10 {
        let next = part_want(500, 4, 1000, 0, w);
        assert_eq!(next, (w * 2).min(SCAN_BATCH));
        w = next;
    }
    assert_eq!(w, SCAN_BATCH);
}
