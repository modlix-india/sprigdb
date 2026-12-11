//! The key-encryption key (KEK): the one key that never encrypts data, only
//! data keys (SE2020).
//!
//! [`KeyProvider`] is the envelope seam a key service fills: `wrap` and
//! `unwrap` are the two calls a cloud KMS or Vault's transit engine offer,
//! so one can replace [`LocalKek`] without touching any data. A wrapped
//! key is `version 1 | nonce (12) | AES-256-GCM(key) and tag (48)`, with
//! the caller's context as additional data, so a wrapped key moved to
//! another context (another key id or purpose) doesn't open.
//!
//! [`LocalKek`] holds the KEK in this process: from `SPRIGDB_KEK` (64 hex
//! characters) or from the file at `SPRIGDB_KEK_FILE`; with neither set,
//! from `<engine dir>/kek.key`, created (mode 0600) on first use with a
//! warning, because a key beside the data protects nothing against a copy
//! of the whole volume. Every node of a data centre should share one KEK.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use sprig_common::Result;

use super::{Secret, err, fill_random, hex, unhex};

/// `SPRIGDB_KEK`: the KEK itself, 64 hex characters.
pub const KEK_VAR: &str = "SPRIGDB_KEK";
/// `SPRIGDB_KEK_FILE`: a file holding the KEK as 64 hex characters.
pub const KEK_FILE_VAR: &str = "SPRIGDB_KEK_FILE";
/// The development default beside the engine's data.
pub const KEK_DEFAULT_NAME: &str = "kek.key";

const WRAP_VERSION: u8 = 1;
/// The length of a wrapped 32-byte key.
pub const WRAPPED_LEN: usize = 1 + 12 + 32 + 16;
const AAD_PREFIX: &[u8] = b"sprigdb kek v1|";

/// Wraps and unwraps data keys with a key-encryption key.
pub trait KeyProvider: Send + Sync + std::fmt::Debug {
    /// Names the KEK without revealing it (`<kind>:<16 hex digits>`), so a
    /// keyring wrapped by another KEK is reported as such.
    fn id(&self) -> String;

    /// `key` wrapped for `context`.
    ///
    /// # Errors
    /// The provider can't be reached or has no randomness.
    fn wrap(&self, context: &[u8], key: &Secret) -> Result<Vec<u8>>;

    /// The key `wrapped` holds, when it was wrapped for `context` by this
    /// provider's KEK.
    ///
    /// # Errors
    /// Another KEK or context, or a damaged wrapped key.
    fn unwrap(&self, context: &[u8], wrapped: &[u8]) -> Result<Secret>;
}

/// A KEK held in this process.
pub struct LocalKek {
    key: LessSafeKey,
    id: String,
    source: String,
}

impl std::fmt::Debug for LocalKek {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalKek")
            .field("id", &self.id)
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl LocalKek {
    /// A KEK of the given bytes; `source` says where it came from (for
    /// messages only).
    ///
    /// # Errors
    /// Never in practice.
    pub fn from_secret(kek: &Secret, source: impl Into<String>) -> Result<Self> {
        let digest = ring::digest::digest(&ring::digest::SHA256, kek.bytes());
        let id = format!("local:{}", hex(&digest.as_ref()[..8]));
        let key =
            LessSafeKey::new(UnboundKey::new(&AES_256_GCM, kek.bytes()).map_err(|_| err("KEK"))?);
        Ok(Self {
            key,
            id,
            source: source.into(),
        })
    }

    /// A KEK from 64 hex characters.
    ///
    /// # Errors
    /// Not 32 bytes of hex.
    pub fn from_hex(s: &str, source: impl Into<String>) -> Result<Self> {
        let source = source.into();
        let b = unhex(s)
            .filter(|b| b.len() == 32)
            .ok_or_else(|| err(format!("{source} doesn't hold a 32-byte hex key")))?;
        let mut a = [0u8; 32];
        a.copy_from_slice(&b);
        Self::from_secret(&Secret::new(a), source)
    }

    /// The KEK in the file at `path`.
    ///
    /// # Errors
    /// The file can't be read or doesn't hold a key.
    pub fn from_file(path: &Path) -> Result<Self> {
        let s = std::fs::read_to_string(path)
            .map_err(|e| err(format!("read the KEK file {}: {e}", path.display())))?;
        Self::from_hex(&s, path.display().to_string())
    }

    /// The process's KEK: [`KEK_VAR`], else the file at [`KEK_FILE_VAR`],
    /// else `<dir>/kek.key`, created when missing.
    ///
    /// # Errors
    /// A named key can't be read, or the default can't be created.
    pub fn from_env(dir: &Path) -> Result<Self> {
        if let Ok(v) = std::env::var(KEK_VAR)
            && !v.trim().is_empty()
        {
            return Self::from_hex(&v, KEK_VAR);
        }
        if let Ok(p) = std::env::var(KEK_FILE_VAR)
            && !p.trim().is_empty()
        {
            return Self::from_file(Path::new(p.trim()));
        }
        let path = dir.join(KEK_DEFAULT_NAME);
        match std::fs::read_to_string(&path) {
            Ok(s) => {
                tracing::warn!(
                    path = %path.display(),
                    "the key-encryption key is in a file beside the data: for development only; \
                     set SPRIGDB_KEK_FILE to a key kept elsewhere"
                );
                Self::from_hex(&s, path.display().to_string())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let kek = Secret::random()?;
                write_new_key(&path, &kek)?;
                // Another process may have created one meanwhile: read what won.
                let won = Self::from_file(&path)?;
                tracing::warn!(
                    path = %path.display(),
                    "created a key-encryption key beside the data: for development only; \
                     set SPRIGDB_KEK_FILE to a key kept elsewhere"
                );
                Ok(won)
            }
            Err(e) => Err(err(format!("read {}: {e}", path.display()))),
        }
    }
}

/// Writes `key` as hex to a new file at `path` (mode 0600). A key another
/// process created meanwhile wins: an existing key is never replaced.
///
/// # Errors
/// The file can't be written.
pub fn write_new_key(path: &Path, key: &Secret) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt as _;
    if let Some(d) = path.parent() {
        std::fs::create_dir_all(d).map_err(|e| err(format!("create {}: {e}", d.display())))?;
    }
    let tmp: PathBuf = path.with_extension("tmp");
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| err(format!("create {}: {e}", tmp.display())))?;
    let mut h = hex(key.bytes());
    let w = f.write_all(h.as_bytes()).and_then(|()| f.sync_all());
    zeroize::Zeroize::zeroize(&mut h);
    w.map_err(|e| err(format!("write {}: {e}", tmp.display())))?;
    std::fs::hard_link(&tmp, path)
        .or_else(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(e)
            }
        })
        .map_err(|e| err(format!("create {}: {e}", path.display())))?;
    let _ = std::fs::remove_file(&tmp);
    Ok(())
}

fn aad(context: &[u8]) -> Vec<u8> {
    let mut a = Vec::with_capacity(AAD_PREFIX.len() + context.len());
    a.extend_from_slice(AAD_PREFIX);
    a.extend_from_slice(context);
    a
}

impl KeyProvider for LocalKek {
    fn id(&self) -> String {
        self.id.clone()
    }

    fn wrap(&self, context: &[u8], key: &Secret) -> Result<Vec<u8>> {
        let mut nonce = [0u8; 12];
        fill_random(&mut nonce)?;
        let mut out = Vec::with_capacity(WRAPPED_LEN);
        out.push(WRAP_VERSION);
        out.extend_from_slice(&nonce);
        let mut body = key.bytes().to_vec();
        let tag = self
            .key
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad(context)),
                &mut body,
            )
            .map_err(|_| err("wrap"))?;
        out.extend_from_slice(&body);
        out.extend_from_slice(tag.as_ref());
        Ok(out)
    }

    fn unwrap(&self, context: &[u8], wrapped: &[u8]) -> Result<Secret> {
        if wrapped.len() != WRAPPED_LEN || wrapped[0] != WRAP_VERSION {
            return Err(err("a wrapped key of an unknown form"));
        }
        let mut nonce = [0u8; 12];
        nonce.copy_from_slice(&wrapped[1..13]);
        let mut body = wrapped[13..].to_vec();
        let plain = self
            .key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad(context)),
                &mut body,
            )
            .map_err(|_| {
                err(format!(
                    "a data key doesn't open with the key-encryption key {} ({}): another KEK, \
                     or a damaged keyring",
                    self.id, self.source
                ))
            })?;
        let mut k = [0u8; 32];
        k.copy_from_slice(&plain[..32]);
        zeroize::Zeroize::zeroize(&mut body);
        Ok(Secret::new(k))
    }
}
