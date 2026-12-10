//! The driver conformance suite (`drivers/conformance`) for the Rust
//! driver: every recorded case replays with the results it recorded and
//! the frames it recorded. `record` (ignored) records the cases again
//! against a live stack:
//!
//! ```text
//! eval "$(tools/live/stack.sh env acme sprig-dev-app | grep -v -- --endpoint | sed 's/^/export /')"
//! cargo test -p sprig-driver --test conformance -- --ignored record
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

mod support;

use std::time::Duration;

use sprig_driver::{Config, Connection, Login, Tls};
use support::conformance::{Case, case_files, recording_proxy, replay, run_steps};
use tokio::net::TcpListener;

fn config(addr: &str, case: &Case, compression: bool) -> Config {
    let mut cfg = Config::new(
        addr,
        Login::Password {
            user: case.user.clone(),
            password: case.password.clone(),
        },
    );
    cfg.tls = Tls::Off;
    cfg.connect_timeout = Duration::from_secs(10);
    if !compression {
        cfg.compression = Vec::new();
    }
    cfg
}

#[tokio::test]
async fn every_recorded_case_replays() {
    let files = case_files();
    assert!(!files.is_empty(), "no cases in drivers/conformance/cases");
    let mut recorded = 0;
    for path in files {
        let case = Case::load(&path);
        if case.frames.is_empty() {
            println!("{}: not recorded yet", case.name);
            continue;
        }
        recorded += 1;
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let server = tokio::spawn(replay(l, case.clone()));
        // The driver offers its codecs; the recorded Welcome chooses none.
        let conn = Connection::connect(&config(&addr, &case, true))
            .await
            .unwrap_or_else(|e| panic!("{}: connect: {e}", case.name));
        let results = run_steps(&conn, &case.steps).await;
        conn.close().await;
        let mismatches = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("the replay ends")
            .unwrap();
        assert!(mismatches.is_empty(), "{}: {mismatches:#?}", case.name);
        assert_eq!(results.len(), case.results.len(), "{}", case.name);
        for (i, (got, want)) in results.iter().zip(&case.results).enumerate() {
            assert_eq!(got, want, "{} step {i}: {}", case.name, case.steps[i]);
        }
        println!(
            "{}: {} steps, {} frames",
            case.name,
            case.steps.len(),
            case.frames.len()
        );
    }
    println!("{recorded} recorded cases replayed");
}

#[tokio::test]
#[ignore = "records the cases against a live stack"]
async fn record() {
    let upstream = std::env::var("SPRIG_LIVE_GW1_NATIVE").expect("SPRIG_LIVE_GW1_NATIVE");
    for path in case_files() {
        let mut case = Case::load(&path);
        let (addr, frames) = recording_proxy(upstream.clone()).await;
        // No compression: the cases keep plain bodies.
        let conn = Connection::connect(&config(&addr, &case, false))
            .await
            .unwrap_or_else(|e| panic!("{}: connect: {e}", case.name));
        case.results = run_steps(&conn, &case.steps).await;
        conn.close().await;
        case.frames = tokio::time::timeout(Duration::from_secs(10), frames)
            .await
            .expect("the proxy ends")
            .unwrap();
        let text = serde_json::to_string_pretty(&case.to_json()).unwrap() + "\n";
        std::fs::write(&path, text).unwrap();
        println!(
            "{}: recorded {} steps, {} frames",
            case.name,
            case.steps.len(),
            case.frames.len()
        );
    }
}
