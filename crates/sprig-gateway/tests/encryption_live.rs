//! Encryption at rest, live (HR-11, SE2020–SE2027): rows written over the
//! MySQL wire reach every node's commit log and snapshot files sealed,
//! never in clear.
//!
//! The administrator creates database `encrest` with rows holding a known
//! marker, then the test reads every file under each node's engine
//! directory (`$SPRIG_LIVE_STATE/engine-<n>`) raw:
//!
//! - each directory is marked encrypted (`ENCRYPTION`) and has a keyring;
//! - no file of the Raft logs (`raft/`, `raft-repl/`), the snapshot files
//!   (`raft-snapshots/`) or the store (`rocksdb/`, SE2023) holds the
//!   marker. The note blobs and stream segments join this list when they
//!   are sealed.
//!
//! ```sh
//! tools/live/stack.sh up 3 && tools/live/stack.sh tenant acme sprig-dev-app
//! eval "$(tools/live/stack.sh env acme sprig-dev-app | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_STATE=$PWD/target/live-stack
//! cargo test -p sprig-gateway --test encryption_live -- --ignored --nocapture
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, SslOpts};

const DB: &str = "encrest";
const MARKER: &str = "ENCREST-LIVE-MARKER";

fn var(k: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set; see this file's header"))
}

/// The directories under `dir` whose files are sealed today.
const SEALED: &[&str] = &["raft", "raft-repl", "raft-snapshots", "rocksdb"];

fn files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        if p.is_dir() {
            files_under(&p, out);
        } else {
            out.push(p);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs `stack.sh up 3`, SPRIG_LIVE_STATE, SPRIG_LIVE_GW1_MYSQL, SPRIG_LIVE_USER, SPRIG_LIVE_PASSWORD; tools/live/README.md"]
async fn rows_reach_every_nodes_logs_and_snapshots_sealed() {
    let addr = var("SPRIG_LIVE_GW1_MYSQL");
    let (host, port) = addr.rsplit_once(':').unwrap();
    let opts = OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port.parse().unwrap())
        .user(Some(var("SPRIG_LIVE_USER")))
        .pass(Some(var("SPRIG_LIVE_PASSWORD")))
        .prefer_socket(false)
        .ssl_opts(SslOpts::default().with_danger_accept_invalid_certs(true));
    let mut c = Conn::new(opts).await.expect("the administrator's login");
    for s in [
        format!("DROP DATABASE IF EXISTS {DB}"),
        format!("CREATE DATABASE {DB}"),
        format!("CREATE TABLE {DB}.t (id INT PRIMARY KEY, v VARCHAR(100), KEY (v))"),
    ] {
        c.query_drop(&s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    for i in 0..300 {
        c.query_drop(format!(
            "INSERT INTO {DB}.t VALUES ({i}, '{MARKER}-{i:06}-0123456789')"
        ))
        .await
        .unwrap();
    }
    let n: i64 = c
        .query_first(format!(
            "SELECT COUNT(*) FROM {DB}.t WHERE v LIKE '{MARKER}%'"
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n, 300);
    // The followers apply and their logs sync; a checkpoint flushes the
    // store's memtables to SST files.
    tokio::time::sleep(Duration::from_secs(35)).await;

    let state = PathBuf::from(var("SPRIG_LIVE_STATE"));
    let mut nodes = 0;
    let mut checked = 0usize;
    for e in std::fs::read_dir(&state).unwrap().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if !name.starts_with("engine-") || !e.path().is_dir() {
            continue;
        }
        let dir = e.path();
        nodes += 1;
        assert_eq!(
            std::fs::read_to_string(dir.join("ENCRYPTION")).unwrap_or_default(),
            "sprigdb encryption v1 on\n",
            "{} isn't marked encrypted",
            dir.display()
        );
        assert!(
            dir.join("keyring").exists(),
            "{}: no keyring",
            dir.display()
        );
        let mut files = Vec::new();
        for d in SEALED {
            files_under(&dir.join(d), &mut files);
        }
        for f in files {
            let Ok(b) = std::fs::read(&f) else { continue };
            checked += b.len();
            assert!(
                !b.windows(MARKER.len()).any(|w| w == MARKER.as_bytes()),
                "{} holds a row in clear",
                f.display()
            );
        }
    }
    println!("{nodes} nodes, {checked} bytes of sealed files read, no marker");
    assert!(nodes >= 1, "no engine directory under {}", state.display());
    assert!(checked > 0, "no log files found");
    c.query_drop(format!("DROP DATABASE {DB}")).await.unwrap();
}
