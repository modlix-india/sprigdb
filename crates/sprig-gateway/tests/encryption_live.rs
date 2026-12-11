//! Encryption at rest, live (HR-11, SE2020–SE2072): rows and stream
//! records written over the MySQL wire reach every node's files sealed,
//! never in clear.
//!
//! The administrator creates database `encrest` with rows holding a known
//! marker and a stream whose records hold it too, then the test reads every
//! file under each node's engine directory (`$SPRIG_LIVE_STATE/engine-<n>`)
//! raw:
//!
//! - each directory is marked encrypted (`ENCRYPTION`) and has a keyring;
//! - no file of the Raft logs (`raft/`, `raft-repl/`), the snapshot files
//!   (`raft-snapshots/`), the store (`rocksdb/`, SE2023), the note blobs
//!   (`raft-notes/`, SE2070), the stream segments (`streams/`, SE2071),
//!   the change log (`changes/`, SE2072), the vector indexes (`vidx/`,
//!   SE2073) or the full-text indexes (`idx/`, SE2074) holds the marker
//!   (full text: its lowercase token);
//! - the change log and the stream segments were read on every node, and
//!   their data files start with a sealed header;
//! - the control: the scan finds the marker in a buffer that holds it, and
//!   the records read back over SQL hold it.
//!
//! ```sh
//! tools/live/stack.sh up 3 && tools/live/stack.sh tenant acme sprig-dev-app
//! eval "$(tools/live/stack.sh env acme sprig-dev-app | grep -v -- --endpoint | sed 's/^/export /')"
//! export SPRIG_LIVE_STATE=$PWD/target/live-stack
//! cargo test -p sprig-gateway --test encryption_live -- --ignored --nocapture
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::many_single_char_names,
    clippy::print_stdout,
    missing_docs
)]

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
const SEALED: &[&str] = &[
    "raft",
    "raft-repl",
    "raft-snapshots",
    "rocksdb",
    "raft-notes",
    "streams",
    "changes",
    "vidx",
    "idx",
];

/// A word the full-text index keeps as a term, lowercase.
const TOKEN: &str = "zqencrestlivetokenzq";

/// Files of those directories that hold no data (manifests, summaries,
/// pool files of zeros) and stay plain.
fn plain_by_design(p: &Path) -> bool {
    let n = p.file_name().unwrap_or_default().to_string_lossy();
    n.ends_with(".json")
        || n.ends_with(".sum")
        || n.contains(".pool")
        || n == "units"
        || n == "holds"
        || n == "cleared"
        || n.ends_with(".tmp")
        || n.ends_with(".lock")
}

fn holds_marker(b: &[u8]) -> bool {
    b.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
}

/// A record value of about 600 bytes that compresses badly (a note blob
/// takes notes of 256 bytes and more), holding the marker.
fn record_value(i: u64) -> String {
    use std::fmt::Write as _;
    let mut v = format!("{MARKER}-{i:06}-");
    let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    while v.len() < 600 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let _ = write!(v, "{x:016x}");
    }
    v
}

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
        format!(
            "CREATE TABLE {DB}.d (id INT PRIMARY KEY, body TEXT NOT NULL, e VECTOR(4) NOT NULL, \
             FULLTEXT KEY ft (body), VECTOR INDEX (e) DISTANCE=cosine)"
        ),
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
    // Full-text and vector indexes over rows holding the token.
    for chunk in (0..200u32).collect::<Vec<_>>().chunks(50) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|i| {
                format!(
                    "({i}, '{TOKEN} {MARKER} words {i}', VEC_FromText('[{}, {}, 1, 0.5]'))",
                    f64::from(i % 97) / 97.0 + 0.01,
                    f64::from(i % 89) / 89.0 + 0.01
                )
            })
            .collect();
        c.query_drop(format!("INSERT INTO {DB}.d VALUES {}", vals.join(",")))
            .await
            .unwrap();
    }
    // A stream whose records hold the marker: segments, note blobs.
    let _ = c.query_drop(format!("DROP STREAM {DB}.ev")).await;
    let s = format!("CREATE STREAM {DB}.ev PARTITIONS 2");
    c.query_drop(&s)
        .await
        .unwrap_or_else(|e| panic!("{s}: {e}"));
    for i in 0..100u64 {
        c.query_drop(format!(
            "INSERT INTO {DB}.ev (key, value) VALUES ('k{i}', '{}')",
            record_value(i)
        ))
        .await
        .unwrap();
    }
    let vals: Vec<String> = c
        .query(format!("SELECT CAST(value AS CHAR) FROM {DB}.ev"))
        .await
        .unwrap();
    assert_eq!(vals.len(), 100);
    assert!(
        vals.iter().all(|v| holds_marker(v.as_bytes())),
        "the control: records hold the marker"
    );
    assert!(
        holds_marker(record_value(7).as_bytes()),
        "the control: the scan sees it"
    );
    let hits: i64 = c
        .query_first(format!(
            "SELECT COUNT(*) FROM {DB}.d WHERE MATCH(body) AGAINST ('{TOKEN}')"
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hits, 200,
        "the control: the full-text index holds the token"
    );
    // The followers apply and their logs sync; a checkpoint flushes the
    // store's memtables to SST files.
    tokio::time::sleep(Duration::from_secs(35)).await;

    let state = PathBuf::from(var("SPRIG_LIVE_STATE"));
    let mut nodes = 0;
    let mut checked = 0usize;
    let mut by_dir: std::collections::BTreeMap<&str, (usize, usize)> =
        std::collections::BTreeMap::new();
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
        for d in SEALED {
            let mut files = Vec::new();
            files_under(&dir.join(d), &mut files);
            let mut node_bytes = 0;
            for f in files {
                let Ok(b) = std::fs::read(&f) else { continue };
                checked += b.len();
                node_bytes += b.len();
                assert!(!holds_marker(&b), "{} holds a row in clear", f.display());
                assert!(
                    !b.windows(TOKEN.len()).any(|w| w == TOKEN.as_bytes()),
                    "{} holds a full-text term in clear",
                    f.display()
                );
                let e = by_dir.entry(d).or_default();
                e.0 += b.len();
                if ["streams", "changes", "raft-notes", "vidx", "idx"].contains(d)
                    && !plain_by_design(&f)
                    && !b.is_empty()
                {
                    assert!(
                        b.starts_with(b"SPRENC1\0"),
                        "{} has no sealed header",
                        f.display()
                    );
                    e.1 += 1;
                }
            }
            if ["streams", "changes"].contains(d) {
                assert!(node_bytes > 0, "{}: nothing read in {d}/", dir.display());
            }
        }
    }
    for (d, (bytes, sealed)) in &by_dir {
        println!("{d}/: {bytes} bytes read, {sealed} data files with a sealed header");
    }
    println!("{nodes} nodes, {checked} bytes of sealed files read, no marker");
    assert!(nodes >= 1, "no engine directory under {}", state.display());
    assert!(checked > 0, "no log files found");
    c.query_drop(format!("DROP STREAM {DB}.ev")).await.unwrap();
    c.query_drop(format!("DROP DATABASE {DB}")).await.unwrap();
}
