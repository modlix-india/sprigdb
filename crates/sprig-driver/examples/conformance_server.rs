//! The conformance suite's replay server, for drivers in other languages
//! (`drivers/conformance/README.md`): serves one case to one client and
//! says whether the client's frames matched.
//!
//! ```text
//! cargo run -p sprig-driver --example conformance_server -- drivers/conformance/cases/01-types.json
//! listening 127.0.0.1:40123
//! ...the driver under test connects, runs the case's steps, closes...
//! PASS 01-types
//! ```
//!
//! The exit code is 0 when the client conformed, 1 when it didn't.

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

#[path = "../tests/support/conformance.rs"]
mod conformance;

use conformance::{Case, replay};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .expect("usage: conformance_server <case.json> [port]");
    let port: u16 = args.next().map_or(0, |p| p.parse().expect("a port"));
    let case = Case::load(std::path::Path::new(&path));
    assert!(!case.frames.is_empty(), "{path}: not recorded");
    let l = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("bind");
    println!("listening {}", l.local_addr().expect("addr"));
    let name = case.name.clone();
    let bad = replay(l, case).await;
    if bad.is_empty() {
        println!("PASS {name}");
    } else {
        for b in &bad {
            println!("MISMATCH {b}");
        }
        println!("FAIL {name}");
        std::process::exit(1);
    }
}
