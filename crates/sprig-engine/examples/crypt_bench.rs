//! The cipher's cost (SE2021): AES-256-CTR in MB/s on one core, for 4 KiB
//! and 1 MiB pieces, and sealed-file writes against plain ones.
//!
//! `cargo run --release -p sprig-engine --example crypt_bench [MiB]`

// A measuring tool: it panics on any failure, and its statistics convert
// between counts and floating point freely.
#![allow(
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::many_single_char_names
)]

use std::os::unix::fs::FileExt as _;
use std::sync::Arc;
use std::time::Instant;

use sprig_engine::crypt::{Ctr, KeyProvider, Keyring, LocalKek, Purpose, SealedFile, Secret};

fn mbps(bytes: usize, secs: f64) -> f64 {
    bytes as f64 / secs / 1e6
}

fn main() {
    let mib: usize = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .unwrap_or(1024);
    let total = mib << 20;
    let c = Ctr::new(&[3; 32]);
    for piece in [4096usize, 1 << 20] {
        let mut buf = vec![0u8; piece];
        let t = Instant::now();
        let mut off = 0u64;
        while (off as usize) < total {
            c.apply(off, &mut buf);
            off += piece as u64;
        }
        let s = t.elapsed().as_secs_f64();
        println!("ctr piece={piece} {:.0} MB/s", mbps(total, s));
    }
    // Sealed vs plain positional writes of 64 KiB pieces, page cache only.
    let dir = std::env::temp_dir().join(format!("crypt-bench-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let kek: Arc<dyn KeyProvider> =
        Arc::new(LocalKek::from_secret(&Secret::new([1; 32]), "bench").unwrap());
    let ring = Keyring::in_memory(kek).unwrap();
    let key = ring.writer_key(Purpose::Node).unwrap();
    let piece = vec![7u8; 64 << 10];
    let file_mib = mib.min(512);
    for sealed in [false, true] {
        let p = dir.join(if sealed { "s" } else { "p" });
        let f = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&p)
            .unwrap();
        let t = Instant::now();
        if sealed {
            let sf = SealedFile::init(f, Some(&key)).unwrap();
            for i in 0..(file_mib << 4) {
                sf.write_all_at(&piece, (i * piece.len()) as u64).unwrap();
            }
        } else {
            for i in 0..(file_mib << 4) {
                f.write_all_at(&piece, (i * piece.len()) as u64).unwrap();
            }
        }
        let s = t.elapsed().as_secs_f64();
        println!(
            "file write sealed={sealed} {:.0} MB/s",
            mbps(file_mib << 20, s)
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
