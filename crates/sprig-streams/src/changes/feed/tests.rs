#![allow(clippy::unwrap_used)]

use std::time::Duration;

use sprig_engine::Engine;
use sprig_engine::keys::{self, kind};
use sprig_engine::txn::TxnOptions;

use super::*;
use crate::changes::ChangeConfig;
use crate::seg::testing::TempDir;

const T: u64 = 7;

fn row(shard: u32, id: u32) -> Vec<u8> {
    keys::encode(T, shard, 5, kind::PRIMARY, 0, &id.to_be_bytes(), None)
}

fn commit(e: &Engine, rows: &[(u32, u32)]) -> u64 {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    for (shard, id) in rows {
        t.put(row(*shard, *id), format!("v{id}").into_bytes())
            .unwrap();
    }
    let c = t.commit().unwrap();
    c.wait().unwrap();
    c.cts().0
}

fn settle(e: &Engine) {
    let until = std::time::Instant::now() + Duration::from_secs(10);
    for (u, _) in e.units() {
        let want = e.consensus().durable_index(u);
        while e.last_applied_of(u) < want && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Reads until `want` changes came (or 10 s), and the positions after each
/// page.
fn drain(f: &mut TenantFeed, want: usize) -> (Vec<FeedChange>, FeedPos) {
    let mut out = Vec::new();
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let mut pos = f.pos();
    while out.len() < want && std::time::Instant::now() < until {
        let p = f.read(1024).unwrap();
        out.extend(p.changes);
        pos = p.pos;
    }
    (out, pos)
}

fn ids(cs: &[FeedChange]) -> Vec<u32> {
    cs.iter()
        .map(|c| u32::from_be_bytes(c.change.key[c.change.key.len() - 4..].try_into().unwrap()))
        .collect()
}

#[test]
fn a_one_unit_tenant_reads_its_log_as_before() {
    let d = TempDir::new("feed-one");
    let e = crate::changes::tests::engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), ChangeConfig::default()).unwrap();
    for i in 0..30u32 {
        commit(&e, &[(0, i)]);
    }
    settle(&e);
    let mut f = TenantFeed::open(&log, T, FeedStart::Oldest, None, MergeConfig::default()).unwrap();
    assert!(!f.is_merged());
    // The same pages, places and tokens as the unit's own reader.
    let mut r = log.reader(T, log.oldest(T), None).unwrap();
    loop {
        let a = f.read(512).unwrap();
        let b = r.read(512).unwrap();
        assert_eq!(
            a.changes
                .iter()
                .map(|c| c.change.clone())
                .collect::<Vec<_>>(),
            b.changes
        );
        assert_eq!(
            a.pos,
            FeedPos::Unit {
                pos: b.pos,
                cts: b.cts
            }
        );
        assert_eq!(a.pos.token(T, true), Token::at(T, b.cts, b.pos, true));
        assert!(!a.pos.token(T, false).is_merged());
        if b.at_end {
            assert!(a.at_end);
            break;
        }
    }
    // A resume from any token gives the rest.
    let mut f = TenantFeed::open(&log, T, FeedStart::Oldest, None, MergeConfig::default()).unwrap();
    let (all, _) = drain(&mut f, 30);
    assert_eq!(ids(&all), (0..30).collect::<Vec<_>>());
    for at in [0usize, 9, 28] {
        let c = &all[at].change;
        let tok = FeedPos::Unit {
            pos: Pos {
                index: c.index,
                seq: c.seq,
            },
            cts: c.cts,
        }
        .token(T, false);
        let back = Token::from_hex(&tok.to_hex()).unwrap();
        let mut g = TenantFeed::open(
            &log,
            T,
            FeedStart::After(FeedPos::of_token(&back)),
            None,
            MergeConfig::default(),
        )
        .unwrap();
        let (rest, _) = drain(&mut g, 29 - at);
        assert_eq!(
            ids(&rest),
            ((u32::try_from(at).unwrap() + 1)..30).collect::<Vec<_>>(),
            "after {at}"
        );
    }
    // A start time leaves out what came before it.
    let mut g = TenantFeed::open(
        &log,
        T,
        FeedStart::At(all[20].change.cts),
        None,
        MergeConfig::default(),
    )
    .unwrap();
    let (rest, _) = drain(&mut g, 10);
    assert_eq!(ids(&rest), (20..30).collect::<Vec<_>>());
}

#[test]
fn a_split_tenant_reads_the_merge_and_an_old_token_goes_on_across_the_split() {
    let d = TempDir::new("feed-split");
    let e = crate::changes::tests::engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), ChangeConfig::default()).unwrap();
    for i in 0..10u32 {
        commit(&e, &[(0, i)]);
    }
    settle(&e);
    // A reader before the split, stopped after its 5th change.
    let mut f = TenantFeed::open(&log, T, FeedStart::Oldest, None, MergeConfig::default()).unwrap();
    let (first, _) = drain(&mut f, 10);
    assert_eq!(ids(&first), (0..10).collect::<Vec<_>>());
    let c5 = &first[4].change;
    let old = FeedPos::Unit {
        pos: Pos {
            index: c5.index,
            seq: c5.seq,
        },
        cts: c5.cts,
    }
    .token(T, false);
    // Then the tenant's rows land in its shard 3 too (a unit of its own),
    // with a commit across both.
    for i in 10..20u32 {
        let rows: Vec<(u32, u32)> = if i % 3 == 0 {
            vec![(0, i), (3, i)]
        } else if i % 2 == 0 {
            vec![(0, i)]
        } else {
            vec![(3, i)]
        };
        commit(&e, &rows);
    }
    settle(&e);
    // The open feed hands over to the merge: every change once, in order.
    let (more, pos) = drain(&mut f, 13);
    assert!(f.is_merged());
    let mut want: Vec<u32> = Vec::new();
    for i in 10..20u32 {
        want.push(i);
        if i % 3 == 0 {
            want.push(i);
        }
    }
    assert_eq!(ids(&more), want, "{more:?}");
    for w in more.windows(2) {
        assert!(w[0].key < w[1].key);
    }
    assert!(pos.token(T, false).is_merged());
    // The old one-unit token resumes with the merge: what came after it.
    let mut g = TenantFeed::open(
        &log,
        T,
        FeedStart::After(FeedPos::of_token(&old)),
        None,
        MergeConfig::default(),
    )
    .unwrap();
    assert!(g.is_merged());
    let (rest, _) = drain(&mut g, 5 + 13);
    let mut w2: Vec<u32> = (5..10).collect();
    w2.extend(&want);
    assert_eq!(ids(&rest), w2);
    // A merged token from the middle resumes after it.
    let mid = Token::merged(T, rest[7].key, false);
    let back = Token::from_hex(&mid.to_hex()).unwrap();
    assert_eq!(back.merge_key(), rest[7].key);
    let mut h = TenantFeed::open(
        &log,
        T,
        FeedStart::After(FeedPos::of_token(&back)),
        None,
        MergeConfig::default(),
    )
    .unwrap();
    let (tail, _) = drain(&mut h, rest.len() - 8);
    assert_eq!(ids(&tail), ids(&rest[8..]));
    // At the end the place moves to the resolved timestamp; nothing more.
    let p = h.read(1024).unwrap();
    assert!(p.changes.is_empty());
    assert!(p.at_end);
}
