//! The plaintext cache of sealed files (SE2077): decrypted 64 KiB chunks
//! of the sealed files that ask for it ([`super::SealedFile::cache_plain`]:
//! stream segments, note blobs, change-log segments), bounded per process.
//!
//! A read of a plain file from the OS page cache is a copy; a read of a
//! sealed file is that copy plus AES-256-CTR over every byte, about 2 GB/s
//! on one Neoverse-N1 core against 8 GB/s for the copy. Readers that read
//! the same bytes again (consumers of a stream, the change feed's
//! observers) would pay the decryption every time. Here they pay it once
//! per chunk while the chunk stays cached.
//!
//! - **Chunks.** A chunk is the plaintext of 64 KiB of a file's body, from
//!   its start up to as far as is known (a file's last chunk may be short).
//!   It is keyed by the file's id (one per open file, so a file written
//!   again under a new key, or a path opened twice, never shares chunks)
//!   and its number.
//! - **Filled on reads.** A read that misses decrypts the rest of its
//!   chunks once and keeps them. Small reads that miss (under 4 KiB: a
//!   batch head while a segment's index is rebuilt) decrypt only what they
//!   read and fill nothing.
//! - **Written through.** A write of a cached file patches the chunks it
//!   touches, and starts the chunks it covers from their first byte: a
//!   tailing reader reads what the writer just wrote without decrypting.
//! - **Never stale.** Each file counts the bytes ever written (its high
//!   mark) and a generation, bumped when a write lands below the high mark
//!   (an overwrite) or the file is cut. A reader notes the generation
//!   before it reads the disk and keeps what it read only if the
//!   generation is unchanged; the writer bumps it after its write and then
//!   patches cached chunks under the same locks. Appends above the high
//!   mark leave the generation alone: a read racing them sees a prefix of
//!   final bytes, and a chunk keeps the longest prefix known.
//! - **Bounded.** 16 shards, each evicting its least recently used chunks
//!   past a sixteenth of the capacity ([`set_capacity`]; the gateway sets
//!   it from `stream.plain_cache_mb`, [`DEFAULT_BYTES`] until then). A
//!   file's chunks go when the file closes. Capacity 0 turns it off.
//!
//! Plaintext files never use it: the OS page cache already holds their
//! plaintext.

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use super::file::{FileCipher, read_up_to};

/// Bytes of plaintext per chunk.
pub const CHUNK: u64 = 64 << 10;
/// [`CHUNK`] as a length.
const CHUNK_LEN: usize = 64 << 10;
/// The capacity until [`set_capacity`] is called (64 MiB).
pub const DEFAULT_BYTES: u64 = 64 << 20;
/// Reads that miss and are shorter than this decrypt only what they read.
const SMALL: usize = 4096;
const SHARDS: usize = 16;
const SC: Ordering = Ordering::SeqCst;

/// One cached chunk: its plaintext from the chunk's start, as far as known.
struct Slot {
    data: Arc<Vec<u8>>,
    tick: u64,
}

struct Shard {
    map: BTreeMap<(u64, u64), Slot>,
    /// Use order: tick -> key.
    lru: BTreeMap<u64, (u64, u64)>,
    bytes: u64,
    tick: u64,
}

impl Shard {
    const fn new() -> Self {
        Self {
            map: BTreeMap::new(),
            lru: BTreeMap::new(),
            bytes: 0,
            tick: 0,
        }
    }

    fn touch(&mut self, key: (u64, u64)) {
        self.tick += 1;
        let t = self.tick;
        if let Some(s) = self.map.get_mut(&key) {
            self.lru.remove(&s.tick);
            s.tick = t;
            self.lru.insert(t, key);
        }
    }

    fn insert(&mut self, key: (u64, u64), data: Arc<Vec<u8>>) {
        self.tick += 1;
        let t = self.tick;
        let n = data.len() as u64;
        if let Some(old) = self.map.insert(key, Slot { data, tick: t }) {
            self.lru.remove(&old.tick);
            self.sub(old.data.len() as u64);
        }
        self.lru.insert(t, key);
        self.add(n);
    }

    fn remove(&mut self, key: (u64, u64)) {
        if let Some(old) = self.map.remove(&key) {
            self.lru.remove(&old.tick);
            self.sub(old.data.len() as u64);
        }
    }

    fn add(&mut self, n: u64) {
        self.bytes += n;
        CACHE.used.fetch_add(n, Ordering::Relaxed);
    }

    fn sub(&mut self, n: u64) {
        self.bytes -= n;
        CACHE.used.fetch_sub(n, Ordering::Relaxed);
    }

    /// Evicts least recently used chunks down to `cap` bytes.
    fn evict(&mut self, cap: u64) {
        while self.bytes > cap {
            let Some((_, key)) = self.lru.pop_first() else {
                break;
            };
            if let Some(old) = self.map.remove(&key) {
                self.sub(old.data.len() as u64);
                CACHE.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

struct Cache {
    shards: [Mutex<Shard>; SHARDS],
    cap: AtomicU64,
    used: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    next_id: AtomicU64,
}

static CACHE: Cache = Cache {
    shards: [const { Mutex::new(Shard::new()) }; SHARDS],
    cap: AtomicU64::new(DEFAULT_BYTES),
    used: AtomicU64::new(0),
    hits: AtomicU64::new(0),
    misses: AtomicU64::new(0),
    evictions: AtomicU64::new(0),
    next_id: AtomicU64::new(1),
};

fn shard_of(key: (u64, u64)) -> &'static Mutex<Shard> {
    let h = key
        .0
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(key.1)
        .wrapping_mul(0xC2B2_AE3D_27D4_EB4F);
    // The top bits are the best mixed.
    &CACHE.shards[usize::try_from(h >> 60).unwrap_or(0) % SHARDS]
}

fn lock(m: &Mutex<Shard>) -> std::sync::MutexGuard<'_, Shard> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn shard_cap() -> u64 {
    CACHE.cap.load(Ordering::Relaxed) / SHARDS as u64
}

/// What the cache holds and how it did since the process started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Its capacity, bytes.
    pub capacity: u64,
    /// Plaintext bytes it holds.
    pub used: u64,
    /// Chunks reads found in it.
    pub hits: u64,
    /// Chunks reads decrypted from disk.
    pub misses: u64,
    /// Chunks evicted to stay under the capacity.
    pub evictions: u64,
}

/// The cache's counts.
#[must_use]
pub fn stats() -> Stats {
    Stats {
        capacity: CACHE.cap.load(Ordering::Relaxed),
        used: CACHE.used.load(Ordering::Relaxed),
        hits: CACHE.hits.load(Ordering::Relaxed),
        misses: CACHE.misses.load(Ordering::Relaxed),
        evictions: CACHE.evictions.load(Ordering::Relaxed),
    }
}

/// Sets the capacity (0: off), evicting down to it.
pub fn set_capacity(bytes: u64) {
    CACHE.cap.store(bytes, Ordering::Relaxed);
    let cap = shard_cap();
    for s in &CACHE.shards {
        lock(s).evict(cap);
    }
}

/// The capacity, bytes.
#[must_use]
pub fn capacity() -> u64 {
    CACHE.cap.load(Ordering::Relaxed)
}

fn on() -> bool {
    CACHE.cap.load(Ordering::Relaxed) > 0
}

/// One open file's place in the cache.
#[derive(Debug)]
pub(crate) struct FileSlots {
    id: u64,
    /// Bumped by overwrites and cuts (module docs).
    generation: AtomicU64,
    /// Plaintext bytes ever written (or found at open).
    high: AtomicU64,
}

impl FileSlots {
    /// A file whose body holds `len` bytes now.
    pub(crate) fn new(len: u64) -> Self {
        Self {
            id: CACHE.next_id.fetch_add(1, Ordering::Relaxed),
            generation: AtomicU64::new(0),
            high: AtomicU64::new(len),
        }
    }

    fn get(&self, chunk: u64) -> Option<Arc<Vec<u8>>> {
        let key = (self.id, chunk);
        let mut s = lock(shard_of(key));
        let d = s.map.get(&key).map(|x| Arc::clone(&x.data))?;
        s.touch(key);
        Some(d)
    }

    /// Keeps `data` as chunk `chunk`, unless the file changed under the
    /// read (`seen`, the generation before it) or a longer prefix is known.
    fn put(&self, chunk: u64, data: Vec<u8>, seen: u64) {
        let key = (self.id, chunk);
        let mut s = lock(shard_of(key));
        if self.generation.load(SC) != seen {
            return;
        }
        if s.map.get(&key).is_some_and(|x| x.data.len() >= data.len()) {
            s.touch(key);
            return;
        }
        s.insert(key, Arc::new(data));
        s.evict(shard_cap());
    }

    /// Reads plaintext `offset..` of `file` (sealed with `c`, its body at
    /// `base`) into `buf` through the cache; returns the bytes read (short
    /// at the end of the file).
    pub(crate) fn read(
        &self,
        file: &File,
        c: &FileCipher,
        base: u64,
        buf: &mut [u8],
        offset: u64,
    ) -> io::Result<usize> {
        let mut done = 0usize;
        while done < buf.len() {
            let at = offset + done as u64;
            let chunk = at / CHUNK;
            let start = chunk * CHUNK;
            let off = usize::try_from(at - start).unwrap_or(0);
            let want = (CHUNK_LEN - off).min(buf.len() - done);
            let seen = self.generation.load(SC);
            let have = if on() { self.get(chunk) } else { None };
            if let Some(d) = &have
                && d.len() >= off + want
            {
                buf[done..done + want].copy_from_slice(&d[off..off + want]);
                CACHE.hits.fetch_add(1, Ordering::Relaxed);
                done += want;
                continue;
            }
            CACHE.misses.fetch_add(1, Ordering::Relaxed);
            let from = have.as_ref().map_or(0, |d| d.len());
            if have.is_none() && (want < SMALL || !on()) {
                // Decrypt only what is read; keep nothing.
                let out = &mut buf[done..done + want];
                let n = read_up_to(file, out, base + at)?;
                c.apply(at, &mut out[..n]);
                done += n;
                if n < want {
                    break;
                }
                continue;
            }
            let mut tmp = vec![0u8; CHUNK_LEN - from];
            let n = read_up_to(file, &mut tmp, base + start + from as u64)?;
            tmp.truncate(n);
            c.apply(start + from as u64, &mut tmp);
            let data = match have {
                Some(d) => {
                    let mut v = Vec::with_capacity(from + n);
                    v.extend_from_slice(&d[..from]);
                    v.extend_from_slice(&tmp);
                    v
                }
                None => tmp,
            };
            let got = data.len().saturating_sub(off).min(want);
            buf[done..done + got].copy_from_slice(&data[off..off + got]);
            done += got;
            if data.len() > from {
                self.put(chunk, data, seen);
            }
            if got < want {
                break;
            }
        }
        Ok(done)
    }

    /// `buf` was written at plaintext `offset` (after the write itself):
    /// patches the chunks it touches and starts those it covers from their
    /// start.
    pub(crate) fn wrote(&self, buf: &[u8], offset: u64) {
        if buf.is_empty() {
            return;
        }
        let end = offset + buf.len() as u64;
        let high = self.high.fetch_max(end, SC);
        if offset < high {
            self.generation.fetch_add(1, SC);
        }
        if !on() {
            return;
        }
        let cap = shard_cap();
        let mut chunk = offset / CHUNK;
        while chunk * CHUNK < end {
            let start = chunk * CHUNK;
            let from = offset.max(start);
            let to = end.min(start + CHUNK);
            let src = &buf[usize::try_from(from - offset).unwrap_or(0)
                ..usize::try_from(to - offset).unwrap_or(buf.len())];
            let woff = usize::try_from(from - start).unwrap_or(0);
            let key = (self.id, chunk);
            let mut s = lock(shard_of(key));
            let mut grew = None;
            if let Some(slot) = s.map.get_mut(&key) {
                let had = slot.data.len();
                if woff <= had {
                    let d = Arc::make_mut(&mut slot.data);
                    let over = (had - woff).min(src.len());
                    d[woff..woff + over].copy_from_slice(&src[..over]);
                    d.extend_from_slice(&src[over..]);
                    grew = Some((d.len() - had) as u64);
                }
            } else if woff == 0 {
                s.insert(key, Arc::new(src.to_vec()));
            }
            if let Some(n) = grew {
                s.add(n);
                s.touch(key);
            }
            s.evict(cap);
            drop(s);
            chunk += 1;
        }
    }

    /// The body was cut (or extended) to `len` bytes.
    pub(crate) fn cut(&self, len: u64) {
        self.high.store(len, SC);
        self.generation.fetch_add(1, SC);
        let first = len / CHUNK;
        let keep = usize::try_from(len - first * CHUNK).unwrap_or(0);
        for m in &CACHE.shards {
            let mut s = lock(m);
            let dead: Vec<(u64, u64)> = s
                .map
                .range((self.id, first)..=(self.id, u64::MAX))
                .map(|(k, _)| *k)
                .collect();
            for k in dead {
                if k.1 == first && keep > 0 {
                    let mut shrunk = 0;
                    if let Some(slot) = s.map.get_mut(&k)
                        && slot.data.len() > keep
                    {
                        shrunk = (slot.data.len() - keep) as u64;
                        Arc::make_mut(&mut slot.data).truncate(keep);
                    }
                    s.sub(shrunk);
                } else {
                    s.remove(k);
                }
            }
        }
    }

    /// The file closed: its chunks go.
    pub(crate) fn forget(&self) {
        for m in &CACHE.shards {
            let mut s = lock(m);
            let dead: Vec<(u64, u64)> = s
                .map
                .range((self.id, 0)..=(self.id, u64::MAX))
                .map(|(k, _)| *k)
                .collect();
            for k in dead {
                s.remove(k);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::cast_possible_truncation,
        clippy::many_single_char_names
    )]

    use std::sync::Arc;

    use super::{CHUNK, stats};
    use crate::crypt::{Keyring, LocalKek, Purpose, Sealer, Secret};

    fn sealer() -> Sealer {
        let kek = LocalKek::from_secret(&Secret::new([9; 32]), "t").unwrap();
        let ring = Keyring::in_memory(Arc::new(kek)).unwrap();
        Sealer::new(Some(ring), Purpose::Tenant(7)).cached()
    }

    fn dir(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("sprig-plain-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn bytes(n: usize, seed: u8) -> Vec<u8> {
        (0..n)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    /// Reads, writes through, overwrites and cuts of a cached sealed file
    /// read what a plain file would, across chunk edges; the disk holds
    /// no plaintext; a reopened file reads the same.
    #[test]
    fn a_cached_sealed_file_reads_what_was_written() {
        let d = dir("rw");
        let p = d.join("f");
        let s = sealer();
        let f = s.create(&p).unwrap();
        let mut want = Vec::new();
        // Appends of odd sizes across chunk edges.
        for (i, n) in [1000usize, 70_000, 3, 200_000, 65_536, 17]
            .into_iter()
            .enumerate()
        {
            let b = bytes(n, i as u8);
            f.write_all_at(&b, want.len() as u64).unwrap();
            want.extend_from_slice(&b);
        }
        let check = |f: &crate::crypt::SealedFile, want: &[u8]| {
            let mut got = vec![0u8; want.len()];
            f.read_exact_at(&mut got, 0).unwrap();
            assert_eq!(got, want);
            for (at, n) in [(0u64, 1usize), (65_535, 2), (70_999, 70_000), (1, 4095)] {
                if at as usize + n > want.len() {
                    continue;
                }
                let mut g = vec![0u8; n];
                f.read_exact_at(&mut g, at).unwrap();
                assert_eq!(g, want[at as usize..at as usize + n]);
            }
            let mut tail = vec![0u8; 100];
            let n = f.read_at(&mut tail, want.len() as u64 - 10).unwrap();
            assert_eq!(n, 10);
            assert!(f.read_exact_at(&mut tail, want.len() as u64 - 10).is_err());
        };
        check(&f, &want);
        check(&f, &want);
        // An overwrite inside cached chunks.
        let b = bytes(100_000, 99);
        f.write_all_at(&b, 50_000).unwrap();
        want[50_000..150_000].copy_from_slice(&b);
        check(&f, &want);
        // A cut, then different bytes where the old ones were.
        f.set_len(100_000).unwrap();
        want.truncate(100_000);
        check(&f, &want);
        let b = bytes(90_000, 5);
        f.write_all_at(&b, 100_000).unwrap();
        want.extend_from_slice(&b);
        check(&f, &want);
        let raw = std::fs::read(&p).unwrap();
        assert!(!raw.windows(32).any(|w| w == &want[200..232]));
        drop(f);
        let f = s.open_rw(&p).unwrap();
        check(&f, &want);
    }

    /// A writer appending while readers read: every read sees the bytes
    /// written before it started (never stale or keystream).
    #[test]
    fn reads_racing_appends_and_overwrites_never_see_stale_bytes() {
        let d = dir("race");
        let p = d.join("f");
        let f = Arc::new(sealer().create(&p).unwrap());
        let total = 40 * super::CHUNK_LEN;
        let written = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let w = {
            let (f, written) = (Arc::clone(&f), Arc::clone(&written));
            std::thread::spawn(move || {
                let mut at = 0usize;
                let mut n = 777usize;
                while at < total {
                    let len = n.min(total - at);
                    // First as 0xEE, then the real bytes: an overwrite.
                    f.write_all_at(&vec![0xEE; len], at as u64).unwrap();
                    f.write_all_at(&bytes(total, 1)[at..at + len], at as u64)
                        .unwrap();
                    at += len;
                    written.store(at as u64, std::sync::atomic::Ordering::SeqCst);
                    n = n * 7 % 50_000 + 1;
                }
            })
        };
        let all = bytes(total, 1);
        let readers: Vec<_> = (0..4u64)
            .map(|r| {
                let (f, written, all) = (Arc::clone(&f), Arc::clone(&written), all.clone());
                std::thread::spawn(move || {
                    let mut x = r + 1;
                    loop {
                        let upto = written.load(std::sync::atomic::Ordering::SeqCst) as usize;
                        if upto == 0 {
                            continue;
                        }
                        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                        let at = (x >> 33) as usize % upto;
                        let n = ((x >> 17) as usize % 200_000).min(upto - at).max(1);
                        let mut g = vec![0u8; n];
                        f.read_exact_at(&mut g, at as u64).unwrap();
                        assert_eq!(g, all[at..at + n], "read {n} at {at} below {upto}");
                        if upto == total {
                            break;
                        }
                    }
                })
            })
            .collect();
        w.join().unwrap();
        for r in readers {
            r.join().unwrap();
        }
        let mut g = vec![0u8; total];
        f.read_exact_at(&mut g, 0).unwrap();
        assert_eq!(g, all);
    }

    /// Hits count once filled, the capacity bounds what is held, and a
    /// closed file's chunks go.
    #[test]
    fn the_cache_hits_stays_bounded_and_forgets_closed_files() {
        let d = dir("bound");
        let s = sealer();
        let f = s.create(&d.join("f")).unwrap();
        let data = bytes(8 * super::CHUNK_LEN, 3);
        f.write_all_at(&data, 0).unwrap();
        let mut g = vec![0u8; data.len()];
        f.read_exact_at(&mut g, 0).unwrap();
        let before = stats();
        f.read_exact_at(&mut g, 0).unwrap();
        assert_eq!(g, data);
        let after = stats();
        assert!(after.hits >= before.hits + 8, "{before:?} {after:?}");
        assert!(after.used >= 8 * CHUNK);
        let big = s.create(&d.join("g")).unwrap();
        let more = bytes(super::DEFAULT_BYTES as usize + 32 * super::CHUNK_LEN, 4);
        big.write_all_at(&more, 0).unwrap();
        let mut h = vec![0u8; more.len()];
        big.read_exact_at(&mut h, 0).unwrap();
        assert_eq!(h, more);
        // Shards hold up to a sixteenth each, plus a chunk being added.
        assert!(
            stats().used <= super::capacity() + 16 * CHUNK,
            "{:?}",
            stats()
        );
        let held = stats().used;
        drop(big);
        drop(f);
        assert!(stats().used < held);
    }
}
