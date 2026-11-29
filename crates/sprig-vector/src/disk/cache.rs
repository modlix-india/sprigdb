//! The page cache of a paged graph: whole node blocks by number, in
//! shards each with a clock (second chance) over its blocks. Its limit can
//! move at any time ([`PageCache::set_capacity`]); a lower one drops
//! blocks at once. It holds only memory the node granted: it asks for it
//! in steps of [`STEP`] at [`Priority::HotBlocks`] (the first to be taken
//! back), and when the node says no it evicts instead of growing.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::memgov::{IndexMemory, Priority, Unmetered};

const SHARDS: usize = 16;
/// Memory is asked for in steps of this many bytes.
pub(super) const STEP: u64 = 8 << 20;

#[derive(Debug)]
struct Slot {
    block: u64,
    data: Arc<[u8]>,
    used: bool,
}

#[derive(Debug, Default)]
struct Shard {
    map: HashMap<u64, usize>,
    slots: Vec<Slot>,
    hand: usize,
    bytes: u64,
}

impl Shard {
    /// Drops blocks by the clock until at most `cap` bytes are held.
    fn fit(&mut self, cap: u64) -> u64 {
        let mut freed = 0u64;
        while self.bytes > cap && !self.slots.is_empty() {
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            if self.slots[self.hand].used {
                self.slots[self.hand].used = false;
                self.hand += 1;
                continue;
            }
            let s = self.slots.swap_remove(self.hand);
            self.map.remove(&s.block);
            if let Some(moved) = self.slots.get(self.hand) {
                self.map.insert(moved.block, self.hand);
            }
            let b = s.data.len() as u64;
            self.bytes -= b;
            freed += b;
        }
        freed
    }
}

/// Counters of a cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
    /// Blocks found in the cache.
    pub hits: u64,
    /// Blocks read from the file.
    pub reads: u64,
    /// Bytes held now.
    pub bytes: u64,
    /// The limit now.
    pub capacity: u64,
}

/// Blocks of one file.
#[derive(Debug)]
pub struct PageCache {
    shards: Vec<Mutex<Shard>>,
    cap: AtomicU64,
    hits: AtomicU64,
    reads: AtomicU64,
    /// Bytes held, all shards.
    held: AtomicU64,
    /// Bytes the node granted so far.
    granted: AtomicU64,
    mem: RwLock<Arc<dyn IndexMemory>>,
}

impl PageCache {
    /// A cache of at most `cap` bytes.
    #[must_use]
    pub fn new(cap: u64) -> Self {
        Self {
            shards: (0..SHARDS).map(|_| Mutex::new(Shard::default())).collect(),
            cap: AtomicU64::new(cap),
            hits: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            held: AtomicU64::new(0),
            granted: AtomicU64::new(0),
            mem: RwLock::new(Arc::new(Unmetered)),
        }
    }

    /// Takes its memory from `m` from now on (what it holds is asked for again).
    pub fn set_memory(&self, m: Arc<dyn IndexMemory>) {
        let g = self.granted.swap(0, Ordering::Relaxed);
        let old = std::mem::replace(
            &mut *self.mem.write().unwrap_or_else(PoisonError::into_inner),
            m,
        );
        old.release(g, Priority::HotBlocks);
        let want = self.held.load(Ordering::Relaxed).div_ceil(STEP) * STEP;
        if want > 0 && self.memory().request(want, Priority::HotBlocks) {
            self.granted.store(want, Ordering::Relaxed);
        } else {
            self.set_capacity(self.capacity());
        }
    }

    fn memory(&self) -> Arc<dyn IndexMemory> {
        Arc::clone(&self.mem.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Bytes the node granted.
    #[must_use]
    pub fn granted(&self) -> u64 {
        self.granted.load(Ordering::Relaxed)
    }

    /// Makes room for `len` more bytes within the grant: asks for a step
    /// when it would pass it. The limit a shard keeps to.
    fn room_for(&self, len: u64) -> u64 {
        let cap = self.cap.load(Ordering::Relaxed);
        let g = self.granted.load(Ordering::Relaxed);
        if self.held.load(Ordering::Relaxed) + len > g && g < cap {
            let step = STEP.min(cap - g).max(len);
            if self.memory().request(step, Priority::HotBlocks) {
                self.granted.fetch_add(step, Ordering::Relaxed);
            }
        }
        cap.min(self.granted.load(Ordering::Relaxed)) / SHARDS as u64
    }

    fn shard(&self, block: u64) -> &Mutex<Shard> {
        // Blocks next to each other land in different shards.
        let h = block.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 60;
        &self.shards[h as usize % SHARDS]
    }

    /// The block, if held (counted as a hit).
    #[must_use]
    pub fn get(&self, block: u64) -> Option<Arc<[u8]>> {
        let mut s = self
            .shard(block)
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let i = *s.map.get(&block)?;
        s.slots[i].used = true;
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(Arc::clone(&s.slots[i].data))
    }

    /// Counts a read from the file.
    pub fn counted_read(&self) {
        self.reads.fetch_add(1, Ordering::Relaxed);
    }

    /// Keeps `data` as block `block` while the limit allows.
    pub fn put(&self, block: u64, data: Arc<[u8]>) {
        let len = data.len() as u64;
        let cap = self.room_for(len);
        if len > cap {
            return;
        }
        let mut s = self
            .shard(block)
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if s.map.contains_key(&block) {
            return;
        }
        let freed = s.fit(cap - len);
        self.held.fetch_sub(freed, Ordering::Relaxed);
        self.held.fetch_add(len, Ordering::Relaxed);
        let at = s.slots.len();
        s.slots.push(Slot {
            block,
            data,
            used: false,
        });
        s.map.insert(block, at);
        s.bytes += len;
    }

    /// Sets the limit; blocks past a lower one go at once. Returns the
    /// bytes freed.
    pub fn set_capacity(&self, cap: u64) -> u64 {
        self.cap.store(cap, Ordering::Relaxed);
        let per = cap / SHARDS as u64;
        let freed: u64 = self
            .shards
            .iter()
            .map(|s| s.lock().unwrap_or_else(PoisonError::into_inner).fit(per))
            .sum();
        self.held.fetch_sub(
            freed.min(self.held.load(Ordering::Relaxed)),
            Ordering::Relaxed,
        );
        // Memory past the new limit goes back to the node.
        let g = self.granted.load(Ordering::Relaxed);
        if g > cap {
            self.granted.store(cap, Ordering::Relaxed);
            self.memory().release(g - cap, Priority::HotBlocks);
        }
        freed
    }

    /// Drops every block (the limit stays).
    pub fn clear(&self) {
        for s in &self.shards {
            let mut s = s.lock().unwrap_or_else(PoisonError::into_inner);
            *s = Shard::default();
        }
        self.held.store(0, Ordering::Relaxed);
    }

    /// The limit.
    #[must_use]
    pub fn capacity(&self) -> u64 {
        self.cap.load(Ordering::Relaxed)
    }

    /// Bytes held.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| s.lock().unwrap_or_else(PoisonError::into_inner).bytes)
            .sum()
    }

    /// Its counters.
    #[must_use]
    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            reads: self.reads.load(Ordering::Relaxed),
            bytes: self.bytes(),
            capacity: self.capacity(),
        }
    }
}

impl Drop for PageCache {
    fn drop(&mut self) {
        let g = self.granted.swap(0, Ordering::Relaxed);
        if g > 0 {
            self.memory().release(g, Priority::HotBlocks);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_to_its_limit_and_drops_at_a_lower_one() {
        let c = PageCache::new(16 * 4096 * 4);
        for b in 0..200u64 {
            c.put(b, Arc::from(vec![b as u8; 4096]));
        }
        assert!(c.bytes() <= c.capacity());
        assert!(c.bytes() >= c.capacity() / 2);
        // A block used since the clock passed survives the next eviction.
        let held: Vec<u64> = (0..200).filter(|b| c.get(*b).is_some()).collect();
        assert!(!held.is_empty());
        assert_eq!(c.get(held[0]).unwrap()[0], held[0] as u8);
        let freed = c.set_capacity(16 * 4096);
        assert!(freed > 0);
        assert!(c.bytes() <= 16 * 4096);
        c.set_capacity(0);
        assert_eq!(c.bytes(), 0);
        c.put(1, Arc::from(vec![1u8; 4096]));
        assert!(c.get(1).is_none());
    }
}
