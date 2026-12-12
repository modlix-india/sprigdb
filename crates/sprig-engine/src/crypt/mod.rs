//! Encryption at rest (HR-11; SE2020–SE2028).
//!
//! ```text
//! KeyProvider (the KEK: wraps and unwraps data keys only; a file or an
//!   environment variable now, a key service later)
//!   └─ Keyring  <engine dir>/keyring: random 32-byte data keys, each kept
//!        wrapped by the KEK
//!        ├─ node keys:    files every tenant shares (RocksDB, the raft-engine
//!        │                log, note blobs)
//!        └─ tenant keys:  one tenant's files on this node (snapshot files,
//!                         change log and stream segments, index files)
//!      plus one temporary key per process, never stored (spill, staging)
//! ```
//!
//! A file is sealed as a 64-byte [`Header`] (magic, key id, purpose, a
//! random salt) and a body that is AES-256-CTR at plaintext offsets under
//! the file's own key, HKDF-SHA256(data key, salt) ([`FileCipher`]), so
//! readers and writers keep their offsets ([`SealedFile`]). A file without
//! the header reads as plaintext: data directories from before encryption
//! keep working (SE2024).
//!
//! Module map: [`provider`] (the KEK), [`keyring`] (data keys),
//! [`ctr`] (the cipher), [`file`] (headers and sealed files), [`sweep`]
//! (which key seals each file, SE2220).

pub mod ctr;
pub mod file;
pub mod keyring;
pub mod plain_cache;
pub mod provider;
pub mod sweep;

pub use ctr::Ctr;
pub use file::{
    Cursor, FileCipher, HEADER_LEN, Header, PAGE_LEN, SealedFile, Sealer, cut_short_header,
    read_holes_at,
};
pub use keyring::{DataKey, Keyring, Purpose};
pub use provider::{KeyProvider, LocalKek};

use zeroize::Zeroize;

/// `SPRIGDB_ENCRYPTION`: `off` turns encryption off for the process (an
/// operator's switch for benchmarks; SE2024). Anything else, or unset: on.
pub const ENCRYPTION_VAR: &str = "SPRIGDB_ENCRYPTION";

/// Whether the process encrypts what it creates ([`ENCRYPTION_VAR`]).
#[must_use]
pub fn enabled_by_env() -> bool {
    !matches!(
        std::env::var(ENCRYPTION_VAR).ok().as_deref().map(str::trim),
        Some(v) if v.eq_ignore_ascii_case("off") || v == "0" || v.eq_ignore_ascii_case("false")
    )
}

/// The marker that records, in a data directory, whether it is encrypted
/// (SE2024).
pub const MARKER_NAME: &str = "ENCRYPTION";
const MARKER_ON: &str = "sprigdb encryption v1 on\n";
const MARKER_PLAIN: &str = "sprigdb encryption v1 plain\n";

/// How an engine's data directory is encrypted.
#[derive(Debug, Clone, Default)]
pub enum Choice {
    /// As the directory's marker says; a new directory follows
    /// [`ENCRYPTION_VAR`] (on unless `off`), with the KEK from
    /// [`LocalKek::from_env`].
    #[default]
    Env,
    /// Plaintext (a new directory is created plain; an encrypted one is
    /// refused).
    Off,
    /// Encrypted with this keyring (tests, the simulator, a scratch engine
    /// sharing its node's keys).
    With(std::sync::Arc<Keyring>),
}

impl Choice {
    /// The keyring, when encrypted.
    #[must_use]
    pub fn keyring(&self) -> Option<&std::sync::Arc<Keyring>> {
        match self {
            Choice::With(k) => Some(k),
            _ => None,
        }
    }
}

/// Whether `dir` already holds engine data (a RocksDB store or log files):
/// a directory made before encryption, kept plain (SE2024).
fn holds_data(dir: &std::path::Path) -> bool {
    if dir.join("rocksdb").join("CURRENT").exists() {
        return true;
    }
    ["raft", "raft-repl"].iter().any(|d| {
        std::fs::read_dir(dir.join(d)).is_ok_and(|mut it| {
            it.any(|e| e.is_ok_and(|e| e.file_name().to_string_lossy().ends_with(".raftlog")))
        })
    })
}

/// The keyring for the engine data directory `dir`, or `None` when it is
/// plaintext (SE2024):
/// - a directory marked encrypted opens its keyring, and is refused with
///   [`Choice::Off`] or `SPRIGDB_ENCRYPTION=off`;
/// - a directory marked plain, or one holding data from before
///   encryption (marked plain now), stays plain, with a warning;
/// - a new directory is marked and encrypted unless encryption is off.
///
/// # Errors
/// The marker can't be read or written, the KEK can't be had, or an
/// encrypted directory is opened with encryption off.
pub fn open_dir(
    dir: &std::path::Path,
    choice: &Choice,
) -> sprig_common::Result<Option<std::sync::Arc<Keyring>>> {
    let want = match choice {
        Choice::Env => enabled_by_env(),
        Choice::Off => false,
        Choice::With(_) => true,
    };
    let marker = dir.join(MARKER_NAME);
    let state = match std::fs::read_to_string(&marker) {
        Ok(s) if s == MARKER_ON => Some(true),
        Ok(s) if s == MARKER_PLAIN => Some(false),
        Ok(_) => return Err(err(format!("{} is damaged", marker.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(err(format!("read {}: {e}", marker.display()))),
    };
    let on = match state {
        Some(true) if !want => {
            return Err(err(format!(
                "the data directory {} is encrypted; it can't be opened with encryption off \
                 ({ENCRYPTION_VAR}=off)",
                dir.display()
            )));
        }
        Some(on) => on,
        None => {
            let on = want && !holds_data(dir);
            keyring::write_atomically(
                &marker,
                if on { MARKER_ON } else { MARKER_PLAIN }.as_bytes(),
            )?;
            on
        }
    };
    if !on {
        if want {
            tracing::warn!(
                dir = %dir.display(),
                "this data directory is not encrypted (made before encryption at rest, or with \
                 encryption off); replace the replica or restore to encrypt it"
            );
        }
        return Ok(None);
    }
    let k = match choice {
        Choice::With(k) => k.clone(),
        _ => Keyring::open(dir, std::sync::Arc::new(LocalKek::from_env(dir)?))?,
    };
    k.register_dir(dir);
    Ok(Some(k))
}

/// Picks the key for index files under a data directory (SE2073): the
/// key of the unit named by the first `u<unit>` in the path (`idx/u<unit>/`,
/// `vidx/u<unit>/`), else the node key. Files are page-aligned (their
/// formats read 4 KiB blocks).
#[derive(Debug)]
pub(crate) struct DirKeys {
    pub(crate) root: std::path::PathBuf,
    pub(crate) keyring: std::sync::Weak<Keyring>,
}

impl sprig_common::seal::DirSealer for DirKeys {
    fn files_for(
        &self,
        path: &std::path::Path,
    ) -> std::sync::Arc<dyn sprig_common::seal::FileSealer> {
        let Some(k) = self.keyring.upgrade() else {
            return sprig_common::seal::PlainFiles::shared();
        };
        let unit = path.strip_prefix(&self.root).ok().and_then(|rest| {
            rest.components().find_map(|c| {
                c.as_os_str()
                    .to_str()?
                    .strip_prefix('u')?
                    .parse::<u64>()
                    .ok()
            })
        });
        let purpose = unit.map_or(Purpose::Node, |u| purpose_of_unit(crate::UnitId(u)));
        std::sync::Arc::new(Sealer::new(Some(k), purpose))
    }
}

/// `SPRIGDB_KEK_DEV`: `allow` lets a node start with its key-encryption
/// key inside its engine directory (development only, SE2029).
pub const KEK_DEV_VAR: &str = "SPRIGDB_KEK_DEV";

/// A node's start check (SE2029): refuses a key-encryption key that would
/// come from inside the engine directory `dir` (the development default
/// `kek.key`, or a `SPRIGDB_KEK_FILE` under `dir`), unless
/// `SPRIGDB_KEK_DEV=allow` or `insecure_cluster` (a test cluster) says
/// development. A plaintext directory, or `SPRIGDB_KEK`, passes. The engine
/// library itself (tests, tools) keeps the development default; only the
/// node's start calls this.
///
/// # Errors
/// `ConfigInvalid`: the KEK is inside the engine directory.
pub fn check_node_kek(dir: &std::path::Path, insecure_cluster: bool) -> sprig_common::Result<()> {
    let plain = match std::fs::read_to_string(dir.join(MARKER_NAME)) {
        Ok(s) => s == MARKER_PLAIN,
        Err(_) => !enabled_by_env(),
    };
    if plain || std::env::var(provider::KEK_VAR).is_ok_and(|v| !v.trim().is_empty()) {
        return Ok(());
    }
    let path = match std::env::var(provider::KEK_FILE_VAR) {
        Ok(p) if !p.trim().is_empty() => std::path::PathBuf::from(p.trim()),
        _ => dir.join(provider::KEK_DEFAULT_NAME),
    };
    let canon = |p: &std::path::Path| {
        p.canonicalize().unwrap_or_else(|_| {
            p.parent().and_then(|d| d.canonicalize().ok()).map_or_else(
                || p.to_path_buf(),
                |d| d.join(p.file_name().unwrap_or_default()),
            )
        })
    };
    if !canon(&path).starts_with(canon(dir)) {
        return Ok(());
    }
    let dev = std::env::var(KEK_DEV_VAR).is_ok_and(|v| v.trim().eq_ignore_ascii_case("allow"));
    if dev || insecure_cluster {
        tracing::warn!(kek = %path.display(), "the key-encryption key is inside the engine directory: development only ({KEK_DEV_VAR}=allow)");
        return Ok(());
    }
    Err(sprig_common::SprigError::new(
        sprig_common::SprigCode::ConfigInvalid,
        format!(
            "the key-encryption key is inside the engine directory ({}): a copy of the data \
             would carry its key. Set {} to a file outside it (a Secret, or a root-only file), \
             or {} to the key itself; {KEK_DEV_VAR}=allow keeps the key beside the data for \
             development",
            path.display(),
            provider::KEK_FILE_VAR,
            provider::KEK_VAR
        ),
    ))
}

/// The purpose of a unit's own files (SE2022): its tenant's key; the node
/// key for the node's own unit and the reserved tenant.
#[must_use]
pub fn purpose_of_unit(unit: crate::UnitId) -> Purpose {
    // sprig-streams' partition-group units: bit 62, the tenant above the
    // low 8 bits (`sprig_streams::seg::group_unit`).
    const GROUP_UNIT: u64 = 1 << 62;
    if unit == crate::NODE_UNIT {
        Purpose::Node
    } else if unit.0 & GROUP_UNIT != 0 && unit.0 < 1 << 63 {
        purpose_of_tenant((unit.0 & !GROUP_UNIT) >> 8)
    } else {
        purpose_of_tenant(crate::shards::unit_tenant(unit))
    }
}

/// The purpose of a tenant's own files (stream partitions, SE2022): the
/// tenant's key; the node key for the reserved tenants.
#[must_use]
pub fn purpose_of_tenant(tenant: u64) -> Purpose {
    if tenant == crate::keys::META_TENANT || tenant == crate::NODE_UNIT.0 {
        Purpose::Node
    } else {
        Purpose::Tenant(tenant)
    }
}

/// The sealer for files of `unit` on an engine with `keyring`
/// ([`purpose_of_unit`]).
#[must_use]
pub fn sealer_for_unit(keyring: Option<&std::sync::Arc<Keyring>>, unit: crate::UnitId) -> Sealer {
    Sealer::new(keyring.cloned(), purpose_of_unit(unit))
}

/// The sealer for files of `tenant` on an engine with `keyring`
/// ([`purpose_of_tenant`]).
#[must_use]
pub fn sealer_for_tenant(keyring: Option<&std::sync::Arc<Keyring>>, tenant: u64) -> Sealer {
    Sealer::new(keyring.cloned(), purpose_of_tenant(tenant))
}

/// The process's temporary key (SE2028): random, held in memory only, so
/// what it seals can't be read once the process ends. `None` when
/// encryption is off ([`ENCRYPTION_VAR`]).
#[must_use]
pub fn temp_key() -> Option<std::sync::Arc<DataKey>> {
    static TEMP: std::sync::OnceLock<Option<std::sync::Arc<DataKey>>> = std::sync::OnceLock::new();
    TEMP.get_or_init(|| {
        if !enabled_by_env() {
            return None;
        }
        let mut id = [0u8; 8];
        fill_random(&mut id).ok()?;
        let secret = Secret::random().ok()?;
        Some(std::sync::Arc::new(DataKey::detached(
            u64::from_be_bytes(id) | 1,
            Purpose::Temp,
            secret,
        )))
    })
    .clone()
}

/// Starts a temporary file (spill, staging) on the new, empty `file`,
/// sealed with the process's temporary key unless encryption is off.
///
/// # Errors
/// The header can't be written.
pub fn create_temp(file: std::fs::File) -> std::io::Result<SealedFile> {
    SealedFile::init(file, temp_key().as_deref())
}

/// Opens the temporary file at `path` for reading.
///
/// # Errors
/// It can't be opened, or it was sealed by another process.
pub fn open_temp(path: &std::path::Path) -> std::io::Result<SealedFile> {
    let f = std::fs::File::open(path)?;
    match temp_key() {
        Some(k) => SealedFile::attach_with_key(f, &k),
        None => SealedFile::attach(f, None),
    }
}

/// A keyring that lives only in memory, under a random KEK (scratch
/// engines, SE2028); `None` when encryption is off.
#[must_use]
pub fn ephemeral_keyring() -> Option<std::sync::Arc<Keyring>> {
    if !enabled_by_env() {
        return None;
    }
    let kek = LocalKek::from_secret(&Secret::random().ok()?, "ephemeral").ok()?;
    Keyring::in_memory(std::sync::Arc::new(kek)).ok()
}

/// A 32-byte key, wiped from memory when dropped. Its `Debug` shows nothing.
#[derive(Clone)]
pub struct Secret([u8; 32]);

impl Secret {
    /// The key `b`.
    #[must_use]
    pub fn new(b: [u8; 32]) -> Self {
        Self(b)
    }

    /// 32 random bytes.
    ///
    /// # Errors
    /// The system has no randomness.
    pub fn random() -> sprig_common::Result<Self> {
        let mut b = [0u8; 32];
        fill_random(&mut b)?;
        Ok(Self(b))
    }

    /// The bytes.
    #[must_use]
    pub fn bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// Fills `b` from the system's random source.
///
/// # Errors
/// The system has no randomness.
pub fn fill_random(b: &mut [u8]) -> sprig_common::Result<()> {
    use ring::rand::SecureRandom as _;
    ring::rand::SystemRandom::new()
        .fill(b)
        .map_err(|_| err("no randomness"))
}

pub(crate) fn err(m: impl Into<String>) -> sprig_common::SprigError {
    sprig_common::SprigError::internal(format!("encryption: {}", m.into()))
}

pub(crate) fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        let _ = write!(s, "{x:02x}");
    }
    s
}

pub(crate) fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

#[cfg(test)]
mod tests;
