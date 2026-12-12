//! The key-version sweep (SE2220): which data key seals each file under an
//! engine directory, read from each file's header.
//!
//! After a key rotation (SE2025) new files are sealed with the newest key
//! of their purpose, and older files keep the key they were written with
//! until compaction, retention or a snapshot rewrites them. The sweep
//! counts the files and bytes each key still seals, so an operator sees
//! when an old key seals nothing more and can be forgotten
//! ([`super::Keyring::forget_unused`]). Files without a header are
//! plaintext (written before encryption, or a store's own small files);
//! a file whose header is damaged is listed by path.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use sprig_common::Result;

use super::file::{HEADER_BYTES, Header};
use super::keyring::KEYRING_NAME;

/// What one key seals.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sealed {
    /// Files.
    pub files: u64,
    /// Their sizes, in bytes.
    pub bytes: u64,
}

/// A sweep's counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Per data key id: the files its headers name.
    pub keys: BTreeMap<u64, Sealed>,
    /// Files without a header.
    pub plain: Sealed,
    /// Files whose header is damaged or cut short.
    pub damaged: Vec<PathBuf>,
}

impl SweepReport {
    /// Whether some file names key `id`.
    #[must_use]
    pub fn names(&self, id: u64) -> bool {
        self.keys.get(&id).is_some_and(|s| s.files > 0)
    }
}

/// Reads the header of every file under `root` (an engine directory),
/// the keyring itself left out. A file that vanishes during the walk
/// (compaction, retention) isn't counted.
///
/// # Errors
/// A directory can't be read.
pub fn sweep_dir(root: &Path) -> Result<SweepReport> {
    let mut report = SweepReport::default();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let rd = match std::fs::read_dir(&dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(sprig_common::SprigError::internal(format!(
                    "key sweep: read {}: {e}",
                    dir.display()
                )));
            }
        };
        for ent in rd.flatten() {
            let path = ent.path();
            let Ok(ft) = ent.file_type() else { continue };
            if ft.is_dir() {
                dirs.push(path);
                continue;
            }
            if !ft.is_file() || (dir == root && ent.file_name() == KEYRING_NAME) {
                continue;
            }
            let Ok(mut file) = std::fs::File::open(&path) else {
                continue;
            };
            let len = file.metadata().map_or(0, |m| m.len());
            let mut head = [0u8; HEADER_BYTES];
            let mut got = 0;
            while got < head.len() {
                match file.read(&mut head[got..]) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => got += read,
                }
            }
            let slot = match Header::decode(&head[..got]) {
                Ok(Some(header)) => report.keys.entry(header.key_id).or_default(),
                Ok(None) => &mut report.plain,
                Err(_) => {
                    report.damaged.push(path);
                    continue;
                }
            };
            slot.files += 1;
            slot.bytes += len;
        }
    }
    report.damaged.sort();
    Ok(report)
}
