//! Elle list-append against a running SprigDB stack's SQL on engine
//! databases: concurrent transactions at SERIALIZABLE and REPEATABLE READ,
//! their history checked by Elle (`elle-cli`). The isolation gate of the
//! engine's lock table (SE823) and of every Raft or apply change since
//! (P10b, SE1100, SE1104): run it on the binary before and after a change.
//!
//! Run it with `tools/live/run.sh elle`: it builds the `sprigdb-elle:dev`
//! image if missing, starts a three-gateway stack (`tools/live/stack.sh up
//! 3`, placement on, tenant `elle`) and runs this test once on gateway 1's
//! MariaDB port (SERIALIZABLE and REPEATABLE READ must both pass) and once on
//! its MySQL port (SERIALIZABLE must pass; MySQL's REPEATABLE READ is not
//! snapshot isolation, on SprigDB as on MySQL, so its verdict is printed
//! only). By hand, against any stack:
//!
//! ```text
//! cargo build -p sprigdb -p sprigctl            # or a release build in SPRIG_LIVE_BIN
//! docker build -t sprigdb-elle:dev deploy/compose/elle
//! SPRIG_LIVE_PLACEMENT=on tools/live/stack.sh up 3
//! tools/live/stack.sh tenant elle elle-pw-1
//! SPRIG_TEST_ELLE=1 SPRIG_TEST_ELLE_RR_SI=1 \
//!   SPRIG_TEST_ELLE_URL="mysql://elle.app:elle-pw-1@127.0.0.1:$(tools/live/stack.sh port 1 mariadb)" \
//!   cargo test -p sprig-testkit --test elle_engine -- --ignored --nocapture
//! ```
//!
//! | Variable | Holds | Default |
//! |---|---|---|
//! | `SPRIG_TEST_ELLE_URL` | `mysql://user:pass@host:port` of a gateway's MySQL or MariaDB port | required |
//! | `SPRIG_TEST_ELLE` | how to run elle-cli (as in `faults_live.rs`): `1` for the `sprigdb-elle:dev` image, an image, or a `.jar` | required |
//! | `SPRIG_TEST_ELLE_RR_SI` | `1`: REPEATABLE READ must be valid snapshot isolation too (the MariaDB port) | off |
//! | `SPRIG_TEST_ELLE_PROCS` | concurrent clients | 16 |
//! | `SPRIG_TEST_ELLE_TXNS` | transactions per client | 150 |
//! | `SPRIG_TEST_ELLE_SEEDS` | runs per isolation level (seeds 1..=N) | 3 |
//!
//! Prints one `ELLE <level> seed <n>: valid ...` line per run. Each run
//! uses a database of its own (`elle_<level>_<seed>`), dropped afterwards.
//! Landed from n-perf2's `p6_elle_engine.rs` (lead-guard, SE1106).

use mysql_async::prelude::Queryable;
use sprig_testkit::faults::elle::{ElleCli, ElleModel, ListAppendOpts, list_append};
use sprig_testkit::faults::history::OpKind;

/// Runs `sql` on a fresh connection, reconnecting on errors such as 39502
/// (the tenant moved to another node: reconnect), up to 10 times.
async fn admin(url: &str, sql: &str) {
    let mut last = None;
    for _ in 0..10 {
        let opts =
            mysql_async::OptsBuilder::from_opts(mysql_async::Opts::from_url(url).expect("url"))
                .prefer_socket(false);
        match mysql_async::Conn::new(opts).await {
            Ok(mut c) => match c.query_drop(sql).await {
                Ok(()) => {
                    let _ = c.disconnect().await;
                    return;
                }
                Err(e) => last = Some(e.to_string()),
            },
            Err(e) => last = Some(e.to_string()),
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    panic!("{sql}: {last:?}");
}

fn env_u32(name: &str, default: u32) -> u32 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[ignore = "live: needs SPRIG_TEST_ELLE_URL and SPRIG_TEST_ELLE; tools/live/run.sh elle"]
#[tokio::test(flavor = "multi_thread")]
async fn elle_list_append_on_a_sprigdb_stack() {
    let url = std::env::var("SPRIG_TEST_ELLE_URL").expect("SPRIG_TEST_ELLE_URL");
    let elle = ElleCli::from_env().expect("SPRIG_TEST_ELLE");
    let rr_si = std::env::var("SPRIG_TEST_ELLE_RR_SI").is_ok_and(|v| v == "1");
    let (procs, txns, seeds) = (
        env_u32("SPRIG_TEST_ELLE_PROCS", 16),
        env_u32("SPRIG_TEST_ELLE_TXNS", 150),
        env_u32("SPRIG_TEST_ELLE_SEEDS", 3),
    );
    let mut bad = Vec::new();
    for (iso, models, must) in [
        ("SERIALIZABLE", &["serializable"][..], true),
        ("REPEATABLE READ", &["snapshot-isolation"][..], rr_si),
    ] {
        for seed in 1..=u64::from(seeds) {
            let schema = format!("elle_{}_{seed}", iso.replace(' ', "_").to_lowercase());
            admin(&url, &format!("DROP DATABASE IF EXISTS `{schema}`")).await;
            admin(&url, &format!("CREATE DATABASE `{schema}`")).await;
            let o = ListAppendOpts {
                processes: procs,
                txns,
                keys: 8,
                max_ops: 4,
                isolation: iso,
                seed,
            };
            let history = list_append(&url, &schema, &o).await.expect("workload");
            let records = history.records();
            let oks = records.iter().filter(|r| r.kind == OpKind::Ok).count();
            let fails = records.iter().filter(|r| r.kind == OpKind::Fail).count();
            let v = elle
                .check(&records, ElleModel::ListAppend, models)
                .expect("elle");
            println!(
                "ELLE {iso} seed {seed}: valid {:?} ok {oks} fail {fails} anomalies {:?}",
                v.valid, v.anomalies
            );
            if must && v.valid != Some(true) {
                bad.push(format!("{iso} seed {seed}: {}", v.detail));
            }
            admin(&url, &format!("DROP DATABASE IF EXISTS `{schema}`")).await;
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}
