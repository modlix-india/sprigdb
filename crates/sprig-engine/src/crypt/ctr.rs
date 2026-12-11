//! AES-256-CTR at byte offsets: the keystream byte at offset `o` is byte
//! `o % 16` of AES(key, big-endian u128 `o / 16`). Each file has its own
//! key ([`super::FileCipher`]), so the counter starts at 0 in every file.
//!
//! Blocks are encrypted in batches: the `aes` crate pipelines a batch on
//! the CPU's AES instructions, found at run time.

use aes::cipher::{BlockCipherEncrypt as _, KeyInit as _};

/// Counter blocks encrypted per batch.
const BATCH: usize = 64;

/// AES-256 in counter mode.
#[derive(Clone)]
pub struct Ctr {
    aes: aes::Aes256,
    /// The first counter block (0 for files: each has its own key).
    iv: u128,
}

impl std::fmt::Debug for Ctr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Ctr(..)")
    }
}

impl Ctr {
    /// The cipher of `key`.
    #[must_use]
    pub fn new(key: &[u8; 32]) -> Self {
        Self::with_iv(key, [0; 16])
    }

    /// The cipher of `key` whose first counter block is `iv` (test vectors).
    #[must_use]
    pub fn with_iv(key: &[u8; 32], iv: [u8; 16]) -> Self {
        Self {
            aes: aes::Aes256::new(&(*key).into()),
            iv: u128::from_be_bytes(iv),
        }
    }

    /// Encrypts or decrypts (the same operation) `data`, which sits at byte
    /// `offset` of the stream.
    pub fn apply(&self, offset: u64, data: &mut [u8]) {
        if data.is_empty() {
            return;
        }
        let mut block = offset / 16;
        // Bytes of the first block's keystream to skip.
        let mut skip = usize::try_from(offset % 16).unwrap_or(0);
        let mut done = 0usize;
        let mut ks = [aes::Block::default(); BATCH];
        while done < data.len() {
            let left = data.len() - done + skip;
            let n = left.div_ceil(16).min(BATCH);
            for (i, b) in ks.iter_mut().take(n).enumerate() {
                *b = aes::Block::from(
                    self.iv
                        .wrapping_add(u128::from(block + i as u64))
                        .to_be_bytes(),
                );
            }
            self.aes.encrypt_blocks(&mut ks[..n]);
            for b in &ks[..n] {
                let k: [u8; 16] = (*b).into();
                let take = (16 - skip).min(data.len() - done);
                if take == 16 {
                    // A whole block: one 128-bit exclusive or.
                    let d: &mut [u8; 16] = (&mut data[done..done + 16])
                        .try_into()
                        .unwrap_or_else(|_| unreachable!());
                    *d = (u128::from_ne_bytes(*d) ^ u128::from_ne_bytes(k)).to_ne_bytes();
                } else {
                    for (d, k) in data[done..done + take]
                        .iter_mut()
                        .zip(&k[skip..skip + take])
                    {
                        *d ^= k;
                    }
                }
                done += take;
                skip = 0;
            }
            block += n as u64;
        }
    }
}
