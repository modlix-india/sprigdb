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
use support::conformance::{Case, case_files, error_json, recording_proxy, replay, run_steps};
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
    if case.redirect {
        cfg.attributes.push(("sprig_redirect".into(), "1".into()));
    }
    cfg
}

/// Logs in as `case` says and runs its steps: one result per step. A
/// redirect case's login may be refused: then its `login` step's result
/// is the refusal, and it has no other step.
async fn run_case(cfg: &Config, case: &Case) -> Vec<serde_json::Value> {
    match Connection::connect(cfg).await {
        Ok(conn) => {
            let results = run_steps(&conn, &case.steps).await;
            conn.close().await;
            results
        }
        Err(e) if case.redirect => vec![error_json(&e)],
        Err(e) => panic!("{}: connect: {e}", case.name),
    }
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
        let results = run_case(&config(&addr, &case, true), &case).await;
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
    // SPRIG_CONFORMANCE_RECORD=04-layout,05-redirect records only those.
    let only: Vec<String> = std::env::var("SPRIG_CONFORMANCE_RECORD")
        .map(|v| v.split(',').map(str::to_owned).collect())
        .unwrap_or_default();
    for path in case_files() {
        let mut case = Case::load(&path);
        if !only.is_empty() && !only.contains(&case.name) {
            continue;
        }
        // A redirect case is recorded through a gateway that doesn't serve
        // the tenant (a 3-gateway stack): the first whose login is
        // redirected.
        let upstreams: Vec<String> = if case.redirect {
            (1..=9)
                .filter_map(|n| std::env::var(format!("SPRIG_LIVE_GW{n}_NATIVE")).ok())
                .collect()
        } else {
            vec![std::env::var("SPRIG_LIVE_GW1_NATIVE").expect("SPRIG_LIVE_GW1_NATIVE")]
        };
        let mut recorded = false;
        for upstream in upstreams {
            let (addr, frames) = recording_proxy(upstream.clone()).await;
            // No compression: the cases keep plain bodies.
            let results = run_case(&config(&addr, &case, false), &case).await;
            let frames = tokio::time::timeout(Duration::from_secs(10), frames)
                .await
                .expect("the proxy ends")
                .unwrap();
            if case.redirect && results[0]["error"]["code"] != 39_502 {
                println!(
                    "{}: {upstream} serves the tenant; trying the next",
                    case.name
                );
                continue;
            }
            case.results = results;
            case.frames = frames;
            recorded = true;
            break;
        }
        assert!(recorded, "{}: no gateway redirected the login", case.name);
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
