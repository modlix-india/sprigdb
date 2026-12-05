//! The crash-point test of files written again (SE1450): a child process
//! appends notes as the log store does (blobs written first, then the log's
//! record, then both synced and only then acknowledged), frees files to the
//! pool as its log is trimmed and takes the next files from it, with the
//! pool writer running; the test kills it with SIGKILL at a random point,
//! again and again in the same directory, and after each kill opens the
//! blobs as recovery does and checks every acknowledged entry the log
//! still holds reads back byte for byte, and that nothing else reads back
//! wrong (a note past the newest file's end is reported torn, and the log
//! is cut there, as the log store does).
//!
//! `SPRIG_BLOBS_CRASH_ROUNDS` sets the number of kills (default 40).

use std::io::{BufRead, BufReader, Read as _, Write as _};
use std::process::{Command, Stdio};

use super::*;
use crate::log::Payload;

const CHILD_DIR: &str = "SPRIG_BLOBS_CRASH_CHILD_DIR";
const ROLL: u64 = 256 << 10;
/// Entries the log keeps behind the newest (older ones are trimmed).
const KEEP: u64 = 300;

fn pick(n: &[u8]) -> bool {
    n.first() == Some(&b'K')
}

fn rng(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

/// Entry `i`'s payload: one note of 300 bytes to 40 KiB.
fn payload(i: u64) -> Vec<u8> {
    let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let len = 300 + usize::try_from(rng(&mut x) % 40_000).unwrap();
    let mut n = vec![b'K'];
    while n.len() < len {
        n.extend_from_slice(&rng(&mut x).to_le_bytes());
    }
    n.truncate(len);
    let mut p = Payload::new();
    p.put(crate::store::Cf::Data, &i.to_le_bytes(), b"v");
    p.note(&n);
    p.into_bytes()
}

fn unit_of(i: u64) -> u64 {
    1 + i % 3
}

/// The log: records `len u32 | crc u32 | index u64 | stored`, back to back.
/// Returns the whole records and where they end.
fn read_log(path: &Path) -> (Vec<(u64, Vec<u8>, u64)>, u64) {
    let mut b = Vec::new();
    if let Ok(mut f) = File::open(path) {
        f.read_to_end(&mut b).unwrap();
    }
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 16 <= b.len() {
        let len = usize::try_from(u32_at(&b, pos)).unwrap();
        if pos + 16 + len > b.len() || crc32(&b[pos + 16..pos + 16 + len]) != u32_at(&b, pos + 4) {
            break;
        }
        out.push((
            u64_at(&b, pos + 8),
            b[pos + 16..pos + 16 + len].to_vec(),
            pos as u64,
        ));
        pos += 16 + len;
    }
    (out, pos as u64)
}

fn read_trim(d: &Path) -> u64 {
    fs::read(d.join("trim")).map_or(0, |b| if b.len() == 8 { u64_at(&b, 0) } else { 0 })
}

fn open(d: &Path) -> Arc<NoteBlobs> {
    let mut b = NoteBlobs::open(d.join("notes"), SyncMode::Full, pick, true).unwrap();
    let m = Arc::get_mut(&mut b).unwrap();
    m.roll_bytes = ROLL;
    m.idle_after = Duration::from_millis(5);
    *lock(&b.grace) = Duration::ZERO;
    b
}

struct NoHolds;

impl BlobHolder for NoHolds {
    fn in_use(&self) -> BTreeSet<u64> {
        BTreeSet::new()
    }
}

/// The child: appends until killed. Not a test on its own.
#[test]
#[ignore = "the child of kill_9_while_appending_on_a_reused_pool"]
fn crash_child() {
    let Ok(d) = std::env::var(CHILD_DIR) else {
        return;
    };
    let dir = PathBuf::from(d);
    let blobs = open(&dir);
    // A holder that refers to nothing: earlier runs' files may go too.
    let holder: Arc<dyn BlobHolder> = Arc::new(NoHolds);
    blobs.set_holder(Arc::downgrade(&holder));
    blobs.set_pool(PoolConfig {
        ahead_files: 2,
        max_files: 6,
        mb_per_sec: 256,
    });
    let logp = dir.join("log");
    let (recs, _) = read_log(&logp);
    let mut next = recs.last().map_or(1, |r| r.0 + 1);
    let mut trim = read_trim(&dir);
    let mut log = OpenOptions::new()
        .append(true)
        .create(true)
        .open(&logp)
        .unwrap();
    let mut seed = next.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1;
    let out = io::stdout();
    loop {
        // One to four entries a sync, as a log batches them.
        let batch = 1 + rng(&mut seed) % 4;
        let mut rec = Vec::new();
        for _ in 0..batch {
            let data = payload(next);
            let stored = blobs
                .take_out(unit_of(next), next, 1, &data)
                .unwrap()
                .unwrap();
            rec.extend_from_slice(&u32::try_from(stored.len()).unwrap().to_le_bytes());
            rec.extend_from_slice(&crc32(&stored).to_le_bytes());
            rec.extend_from_slice(&next.to_le_bytes());
            rec.extend_from_slice(&stored);
            next += 1;
        }
        // The blobs before the log record that refers to them.
        blobs.write_out().unwrap();
        log.write_all(&rec).unwrap();
        blobs.sync().unwrap();
        log.sync_data().unwrap();
        writeln!(out.lock(), "ACK {}", next - 1).unwrap();
        // Now and then a pause, so the pool writer gets its turn.
        if rng(&mut seed).is_multiple_of(50) {
            std::thread::sleep(Duration::from_millis(15));
        }
        // The log trimmed (durably) before files go.
        if next > trim + 2 * KEEP {
            trim = next - KEEP;
            let tmp = dir.join("trim.tmp");
            let mut tf = File::create(&tmp).unwrap();
            tf.write_all(&trim.to_le_bytes()).unwrap();
            tf.sync_data().unwrap();
            drop(tf);
            fs::rename(&tmp, dir.join("trim")).unwrap();
            File::open(&dir).unwrap().sync_all().unwrap();
            *lock(&blobs.next_collect) = None;
            blobs.collect(&|_| Some(trim));
            writeln!(out.lock(), "REUSED {}", blobs.reused_files()).unwrap();
        }
    }
}

/// See the module docs.
#[test]
fn kill_9_while_appending_on_a_reused_pool() {
    let rounds: u64 = std::env::var("SPRIG_BLOBS_CRASH_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(40);
    let d = std::env::temp_dir().join(format!("sprig-blobcrash-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut x = 0x5DEE_CE66_D1CE_4E5Bu64;
    let (mut reused, mut checked, mut torn_seen) = (0u64, 0u64, 0u64);
    for round in 0..rounds {
        let mut child = Command::new(&exe)
            .args([
                "log::blobs::crash_tests::crash_child",
                "--exact",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_DIR, &d)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let acked = Arc::new(AtomicU64::new(0));
        let child_reuses = Arc::new(AtomicU64::new(0));
        let reader = {
            let (acked, child_reuses) = (Arc::clone(&acked), Arc::clone(&child_reuses));
            std::thread::spawn(move || {
                for l in BufReader::new(stdout).lines().map_while(Result::ok) {
                    if let Some(n) = l.strip_prefix("ACK ") {
                        acked.store(n.parse().unwrap(), Ordering::Release);
                    } else if let Some(n) = l.strip_prefix("REUSED ") {
                        child_reuses.store(n.parse().unwrap(), Ordering::Release);
                    }
                }
            })
        };
        // The child starts by exec'ing this test binary, which on a busy
        // machine can take longer than the shortest kill delay: wait for its
        // first acknowledgement (at most 60 s), then let it run long enough
        // to roll a few files, and kill it anywhere (SE1554).
        let started = std::time::Instant::now();
        while acked.load(Ordering::Acquire) == 0 && started.elapsed() < Duration::from_secs(60) {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(150 + rng(&mut x) % 900));
        child.kill().unwrap();
        child.wait().unwrap();
        reader.join().unwrap();
        let acked = acked.load(Ordering::Acquire);
        reused += child_reuses.load(Ordering::Acquire);
        assert!(acked > 0, "round {round}: the child acknowledged nothing");
        // Recovery.
        let trim = read_trim(&d);
        let logp = d.join("log");
        let (recs, end) = read_log(&logp);
        let b = open(&d);
        let mut cut = end;
        let mut last = 0;
        for (i, stored, at) in &recs {
            last = *i;
            if *i < trim {
                continue;
            }
            match b.put_back(unit_of(*i), *i, 1, stored) {
                Ok(Some(got)) => {
                    assert_eq!(got, payload(*i), "round {round}: entry {i} read back wrong");
                    checked += 1;
                }
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    assert!(
                        *i > acked,
                        "round {round}: acknowledged entry {i} lost: {e}"
                    );
                    torn_seen += 1;
                    cut = *at;
                    last = *i - 1;
                    break;
                }
                other => panic!("round {round}: entry {i} (acked {acked}): {other:?}"),
            }
        }
        assert!(
            last >= acked,
            "round {round}: acknowledged up to {acked}, the log ends at {last}"
        );
        drop(b);
        // The log store cuts a torn tail; the child goes on from there.
        OpenOptions::new()
            .write(true)
            .open(&logp)
            .unwrap()
            .set_len(cut)
            .unwrap();
    }
    eprintln!(
        "kill -9 rounds {rounds}: {checked} entries checked, {torn_seen} torn tails cut, \
         {reused} files taken from the pool"
    );
    assert!(reused > 0, "no file was written again");
    let _ = fs::remove_dir_all(&d);
}
