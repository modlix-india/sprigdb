//! Encryption of everything a backup writes, and the names of its chunks.
//!
//! [`KeyProvider`] hands out one data key per tenant. [`TenantKeys`] is
//! the provider (SE2026, SE2027): each tenant has random keys of its own,
//! stored in the backup target beside its backups
//! (`keys/<tenant>/<created ms>-<id>.key`), each wrapped by the key in the
//! installation's key file ([`KeyFile`], the data centre's backup KEK until
//! a key service replaces it). Destroying a tenant's key objects makes
//! every copy of its backups unreadable (crypto-shredding). Backups sealed
//! before (keys derived from the key file with HKDF-SHA256 per tenant)
//! still open: the derived key is kept as an older key.
//!
//! A sealed object is `magic "SPRBKE1\0" | key id (8) | nonce (12) |
//! AES-256-GCM ciphertext and tag`, with the object's name as the
//! additional data, so an object moved to another name doesn't open.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::hkdf;
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use sprig_common::{Result, SprigError};

use crate::target::BackupTarget;

const MAGIC: &[u8; 8] = b"SPRBKE1\0";
const HEAD: usize = 8 + 8 + 12;

/// One tenant's keys: one for sealing, one for chunk names; and the
/// tenant's older keys, which still open what they sealed.
pub struct DataKey {
    seal: LessSafeKey,
    name: hmac::Key,
    id: [u8; 8],
    older: Vec<DataKey>,
}

impl std::fmt::Debug for DataKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataKey")
            .field("id", &hex(&self.id))
            .finish_non_exhaustive()
    }
}

/// Where backups get their keys.
pub trait KeyProvider: Send + Sync {
    /// The keys of `tenant`.
    ///
    /// # Errors
    /// The key can't be read.
    fn key_for(&self, tenant: u64) -> Result<DataKey>;

    /// The keys of `tenant` for its objects in `target`. By default
    /// [`KeyProvider::key_for`].
    ///
    /// # Errors
    /// The key can't be read or made.
    fn key_in(&self, target: &dyn BackupTarget, tenant: u64) -> Result<DataKey> {
        let _ = target;
        self.key_for(tenant)
    }

    /// Destroys every key of `tenant` in `target`, so none of its backups
    /// there can be read again (SE2026); returns how many went. By default
    /// refused: a derived key can't be destroyed.
    ///
    /// # Errors
    /// The provider can't destroy keys, or the storage failed.
    fn destroy(&self, target: &dyn BackupTarget, tenant: u64) -> Result<usize> {
        let _ = (target, tenant);
        Err(err(
            "this key provider derives keys; they can't be destroyed",
        ))
    }
}

/// A tenant's random backup keys kept in the backup target, wrapped by the
/// key file's key (module docs).
pub struct TenantKeys {
    file: KeyFile,
    kek: sprig_engine::crypt::LocalKek,
    /// By target and tenant: when read, and the key objects' names and
    /// keys, oldest first.
    cache: std::sync::Mutex<std::collections::HashMap<(String, u64), (std::time::Instant, Keys)>>,
}

type Keys = Vec<(String, sprig_engine::crypt::Secret)>;

/// How long a tenant's keys are used before they are read from the target
/// again, so keys destroyed through another node stop being used within
/// this (SE2026).
const KEYS_TTL: std::time::Duration = std::time::Duration::from_secs(300);

impl std::fmt::Debug for TenantKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantKeys")
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

/// Whether `name` is a key object (`<created ms>-<id>.key`).
fn is_key_object(name: &str) -> bool {
    std::path::Path::new(name)
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("key"))
}

/// Where a tenant's key objects are.
#[must_use]
pub fn keys_prefix(tenant: u64) -> String {
    format!("keys/{tenant}/")
}

/// The name of a tenant's first key: one name, so nodes that find no key
/// at once all make it with a conditional write and exactly one wins
/// (SE2075). It sorts before every later key (`<created ms>-<id>.key`).
fn first_key_name(tenant: u64) -> String {
    format!("{}{:020}-{}.key", keys_prefix(tenant), 0, "0".repeat(16))
}

impl TenantKeys {
    /// Keys wrapped by `file`'s key.
    ///
    /// # Errors
    /// Never in practice.
    pub fn new(file: KeyFile) -> Result<Self> {
        let kek = sprig_engine::crypt::LocalKek::from_secret(
            &sprig_engine::crypt::Secret::new(file.master),
            file.path.display().to_string(),
        )?;
        Ok(Self {
            file,
            kek,
            cache: std::sync::Mutex::default(),
        })
    }

    fn lock(
        &self,
    ) -> std::sync::MutexGuard<
        '_,
        std::collections::HashMap<(String, u64), (std::time::Instant, Keys)>,
    > {
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The tenant's key objects in `target`, read (or the first one made).
    fn secrets(&self, target: &dyn BackupTarget, tenant: u64) -> Result<Keys> {
        use sprig_engine::crypt::KeyProvider as _;
        let at = (target.describe(), tenant);
        if let Some((when, v)) = self.lock().get(&at)
            && when.elapsed() < KEYS_TTL
        {
            return Ok(v.clone());
        }
        let mut out = Vec::new();
        for name in target.list(&keys_prefix(tenant))? {
            if !is_key_object(&name) {
                continue;
            }
            let Some(w) = target.get(&name)? else {
                continue;
            };
            let k = self.kek.unwrap(name.as_bytes(), &w).map_err(|e| {
                err(format!(
                    "{name} doesn't open with the backup key file {}: {e}",
                    self.file.path.display()
                ))
            })?;
            out.push((name, k));
        }
        if out.is_empty() {
            // Nodes that find no key at once (a leader's first archive, a
            // follower's) race to make it: a conditional write, then every
            // one reads back the key that won, so they all seal with it
            // (SE2075; each making and caching its own made objects that
            // another node couldn't open).
            let name = first_key_name(tenant);
            let mine = sprig_engine::crypt::Secret::random()?;
            let made = target.put_if_absent(&name, &self.kek.wrap(name.as_bytes(), &mine)?)?;
            let mut stored = target.get(&name)?;
            for _ in 0..20 {
                if stored.is_some() {
                    break;
                }
                // Another node's write is still landing (S3 answers 409).
                std::thread::sleep(std::time::Duration::from_millis(100));
                stored = target.get(&name)?;
            }
            let w =
                stored.ok_or_else(|| err(format!("{name}: the tenant's first key vanished")))?;
            let k = self.kek.unwrap(name.as_bytes(), &w).map_err(|e| {
                err(format!(
                    "{name} doesn't open with the backup key file {}: {e}",
                    self.file.path.display()
                ))
            })?;
            if made {
                tracing::info!(tenant, key = %name, "made the tenant's backup key");
            }
            out.push((name, k));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        self.lock()
            .insert(at, (std::time::Instant::now(), out.clone()));
        Ok(out)
    }
}

impl KeyProvider for TenantKeys {
    fn key_for(&self, tenant: u64) -> Result<DataKey> {
        derive(&self.file.master, tenant)
    }

    fn key_in(&self, target: &dyn BackupTarget, tenant: u64) -> Result<DataKey> {
        let mut keys = self.secrets(target, tenant)?;
        let Some((_, newest)) = keys.pop() else {
            return Err(err("no tenant key"));
        };
        let mut key = derive(newest.bytes(), tenant)?;
        for (_, k) in keys.iter().rev() {
            key.older.push(derive(k.bytes(), tenant)?);
        }
        // Backups sealed before tenant keys.
        key.older.push(derive(&self.file.master, tenant)?);
        Ok(key)
    }

    fn destroy(&self, target: &dyn BackupTarget, tenant: u64) -> Result<usize> {
        let names: Vec<String> = target
            .list(&keys_prefix(tenant))?
            .into_iter()
            .filter(|n| is_key_object(n))
            .collect();
        for n in &names {
            target.delete(n)?;
        }
        self.lock().retain(|(_, t), _| *t != tenant);
        tracing::warn!(tenant, keys = names.len(), target = %target.describe(), "destroyed the tenant's backup keys");
        Ok(names.len())
    }
}

/// A per-installation key in a file.
pub struct KeyFile {
    master: [u8; 32],
    path: PathBuf,
}

impl std::fmt::Debug for KeyFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyFile")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

fn err(m: impl Into<String>) -> SprigError {
    SprigError::internal(format!("backup key: {}", m.into()))
}

pub(crate) fn hex(b: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        let _ = write!(s, "{x:02x}");
    }
    s
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

impl KeyFile {
    /// Reads the key at `path`, or creates it (64 hex characters, mode
    /// 0600) when the file doesn't exist.
    ///
    /// # Errors
    /// The file can't be read or written, or doesn't hold a key.
    pub fn open_or_create(path: impl Into<PathBuf>) -> Result<KeyFile> {
        let path = path.into();
        match std::fs::read_to_string(&path) {
            Ok(s) => {
                let b = unhex(&s).filter(|b| b.len() == 32).ok_or_else(|| {
                    err(format!("{} doesn't hold a 32-byte hex key", path.display()))
                })?;
                let mut master = [0u8; 32];
                master.copy_from_slice(&b);
                Ok(KeyFile { master, path })
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let mut master = [0u8; 32];
                SystemRandom::new()
                    .fill(&mut master)
                    .map_err(|_| err("no randomness"))?;
                write_new_key(&path, &master)?;
                tracing::info!(path = %path.display(), "created the backup key file");
                Ok(KeyFile { master, path })
            }
            Err(e) => Err(err(format!("read {}: {e}", path.display()))),
        }
    }

    /// The file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn write_new_key(path: &Path, master: &[u8; 32]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt as _;
    if let Some(d) = path.parent() {
        std::fs::create_dir_all(d).map_err(|e| err(format!("create {}: {e}", d.display())))?;
    }
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| err(format!("create {}: {e}", tmp.display())))?;
    f.write_all(hex(master).as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|e| err(format!("write {}: {e}", tmp.display())))?;
    // A key another process created meanwhile wins: never replace one.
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

struct Len(usize);

impl hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

impl KeyProvider for KeyFile {
    fn key_for(&self, tenant: u64) -> Result<DataKey> {
        derive(&self.master, tenant)
    }
}

/// Derives a tenant's keys from a master key.
///
/// # Errors
/// Never in practice (the lengths are fixed).
pub fn derive(master: &[u8; 32], tenant: u64) -> Result<DataKey> {
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, b"sprigdb backup v1").extract(master);
    let t = tenant.to_be_bytes();
    let mut seal = [0u8; 32];
    let mut name = [0u8; 32];
    prk.expand(&[b"seal", &t], Len(32))
        .and_then(|o| o.fill(&mut seal))
        .map_err(|_| err("derive"))?;
    prk.expand(&[b"name", &t], Len(32))
        .and_then(|o| o.fill(&mut name))
        .map_err(|_| err("derive"))?;
    let digest = ring::digest::digest(&ring::digest::SHA256, &seal);
    let mut id = [0u8; 8];
    id.copy_from_slice(&digest.as_ref()[..8]);
    Ok(DataKey {
        seal: LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &seal).map_err(|_| err("key"))?),
        name: hmac::Key::new(hmac::HMAC_SHA256, &name),
        id,
        older: Vec::new(),
    })
}

impl DataKey {
    /// Seals `plain` as the object `name`.
    ///
    /// # Errors
    /// No randomness for the nonce.
    pub fn seal(&self, name: &str, plain: &[u8]) -> Result<Vec<u8>> {
        self.seal_built(name, plain.len(), |out| out.extend_from_slice(plain))
    }

    /// Seals as the object `name` the body `build` appends to the buffer it
    /// is given (about `len` bytes): the body is written once, where it is
    /// sealed (SE1751: a segment's entries go straight in, each dropped
    /// once copied, with no separate body).
    ///
    /// # Errors
    /// No randomness for the nonce.
    pub fn seal_built(
        &self,
        name: &str,
        len: usize,
        build: impl FnOnce(&mut Vec<u8>),
    ) -> Result<Vec<u8>> {
        let mut nonce = [0u8; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| err("no randomness"))?;
        // One buffer, sealed where it lies: a copy of the body and the
        // tag's append (a reallocation) held a large segment three times.
        let mut out = Vec::with_capacity(HEAD + len + 16);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&self.id);
        out.extend_from_slice(&nonce);
        build(&mut out);
        let tag = self
            .seal
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(name.as_bytes()),
                &mut out[HEAD..],
            )
            .map_err(|_| err("seal"))?;
        out.extend_from_slice(tag.as_ref());
        Ok(out)
    }

    /// Opens what [`DataKey::seal`] wrote for `name`.
    ///
    /// # Errors
    /// Not a sealed object, another key, another name, or changed bytes.
    pub fn open(&self, name: &str, sealed: &[u8]) -> Result<Vec<u8>> {
        if sealed.len() < HEAD + 16 || &sealed[..8] != MAGIC {
            return Err(err(format!("{name} is not a sealed backup object")));
        }
        if sealed[8..16] != self.id {
            if let Some(k) = self.older.iter().find(|k| sealed[8..16] == k.id) {
                return k.open(name, sealed);
            }
            return Err(err(format!(
                "{name} was sealed with another key (key id {}, this installation's {}): \
                 another installation's, or the tenant's keys were destroyed",
                hex(&sealed[8..16]),
                hex(&self.id)
            )));
        }
        let mut nonce = [0u8; 12];
        nonce.copy_from_slice(&sealed[16..HEAD]);
        let mut body = sealed[HEAD..].to_vec();
        let n = self
            .seal
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(name.as_bytes()),
                &mut body,
            )
            .map_err(|_| err(format!("{name} doesn't open: changed or damaged")))?
            .len();
        body.truncate(n);
        Ok(body)
    }

    /// The content name of a chunk: a keyed hash, so equal chunks get one
    /// name and names reveal nothing about the content.
    #[must_use]
    pub fn chunk_name(&self, content: &[u8]) -> String {
        hex(&hmac::sign(&self.name, content).as_ref()[..16])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_open_and_tamper() {
        let k = derive(&[7u8; 32], 5).unwrap();
        let s = k.seal("a/b", b"hello").unwrap();
        assert_eq!(k.open("a/b", &s).unwrap(), b"hello");
        assert!(k.open("a/c", &s).is_err(), "another name");
        let mut t = s.clone();
        let last = t.len() - 1;
        t[last] ^= 1;
        assert!(k.open("a/b", &t).is_err(), "changed bytes");
        let other = derive(&[7u8; 32], 6).unwrap();
        assert!(other.open("a/b", &s).is_err(), "another tenant's key");
        assert_eq!(k.chunk_name(b"x"), k.chunk_name(b"x"));
        assert_ne!(k.chunk_name(b"x"), other.chunk_name(b"x"));
    }

    /// A segment sealed as it is built opens to the body
    /// `encode_segment` writes, and decodes to its entries.
    #[test]
    fn a_segment_sealed_as_built_is_the_segment() {
        use crate::archive::{decode_segment, encode_segment, encode_segment_into, segment_len};
        use sprig_engine::log::LogEntry;
        let k = derive(&[7u8; 32], 5).unwrap();
        let entries = vec![
            LogEntry::new(1, 4, b"four".to_vec()),
            LogEntry::new(1, 6, vec![9u8; 300_000]),
            LogEntry::new(2, 7, Vec::new()),
        ];
        let body = encode_segment(3, &entries);
        assert_eq!(segment_len(&entries), body.len());
        let sealed = k
            .seal_built("t/log/s", segment_len(&entries), |out| {
                encode_segment_into(out, 3, entries.clone());
            })
            .unwrap();
        assert_eq!(k.open("t/log/s", &sealed).unwrap(), body);
        let got = decode_segment(3, &body).unwrap();
        let idx: Vec<(u64, usize)> = got.iter().map(|a| (a.index, a.data.len())).collect();
        assert_eq!(idx, vec![(4, 4), (6, 300_000), (7, 0)]);
    }

    /// Tenant keys live wrapped in the target; backups sealed with the
    /// derived key still open; destroying the keys makes the tenant's
    /// objects unreadable (SE2026, SE2027).
    #[test]
    fn tenant_keys_are_kept_in_the_target_and_can_be_destroyed() {
        let d = std::env::temp_dir().join(format!("sprig-bk-tk-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let file = KeyFile::open_or_create(d.join("backup.key")).unwrap();
        let legacy = derive(&file.master, 9).unwrap();
        let old = legacy.seal("t/old", b"before tenant keys").unwrap();
        let target = crate::target::LocalDir::new(d.join("store"));
        let keys = TenantKeys::new(file).unwrap();
        let k = keys.key_in(&target, 9).unwrap();
        assert_ne!(k.id, legacy.id);
        let names = target.list(&keys_prefix(9)).unwrap();
        assert_eq!(names.len(), 1);
        // Wrapped: the object isn't the key.
        let raw = target.get(&names[0]).unwrap().unwrap();
        assert_eq!(raw.len(), sprig_engine::crypt::provider::WRAPPED_LEN);
        let new = k.seal("t/new", b"after").unwrap();
        assert_eq!(k.open("t/old", &old).unwrap(), b"before tenant keys");
        assert_eq!(k.open("t/new", &new).unwrap(), b"after");
        // Another process reads the same key from the target.
        let keys2 =
            TenantKeys::new(KeyFile::open_or_create(d.join("backup.key")).unwrap()).unwrap();
        assert_eq!(
            keys2
                .key_in(&target, 9)
                .unwrap()
                .open("t/new", &new)
                .unwrap(),
            b"after"
        );
        // Another tenant's key doesn't open it.
        assert!(
            keys.key_in(&target, 10)
                .unwrap()
                .open("t/new", &new)
                .is_err()
        );
        // Shredded: gone for every reader.
        assert_eq!(keys.destroy(&target, 9).unwrap(), 1);
        let after = keys2.key_in(&target, 9);
        // keys2's cache still holds it until it reads again; a fresh reader
        // makes a new key, which can't open the old objects.
        drop(after);
        let keys3 =
            TenantKeys::new(KeyFile::open_or_create(d.join("backup.key")).unwrap()).unwrap();
        let e = keys3
            .key_in(&target, 9)
            .unwrap()
            .open("t/new", &new)
            .unwrap_err()
            .to_string();
        assert!(e.contains("destroyed"), "{e}");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// SE2075: nodes that find no key at once all end up with one key, the
    /// one the conditional write let through, and open each other's objects.
    #[test]
    fn racing_nodes_make_one_first_key() {
        let d = std::env::temp_dir().join(format!("sprig-bk-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        KeyFile::open_or_create(d.join("backup.key")).unwrap();
        let target = std::sync::Arc::new(crate::target::LocalDir::new(d.join("store")));
        for tenant in 0..10u64 {
            let go = std::sync::Arc::new(std::sync::Barrier::new(4));
            let keys: Vec<DataKey> = (0..4)
                .map(|_| {
                    let (target, go, p) = (target.clone(), go.clone(), d.join("backup.key"));
                    std::thread::spawn(move || {
                        // A node of its own: its own cache.
                        let node = TenantKeys::new(KeyFile::open_or_create(p).unwrap()).unwrap();
                        go.wait();
                        node.key_in(target.as_ref(), tenant).unwrap()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect();
            assert_eq!(target.list(&keys_prefix(tenant)).unwrap().len(), 1);
            for a in &keys {
                assert_eq!(a.id, keys[0].id, "tenant {tenant}: two keys");
                let s = a.seal("t/x", b"row").unwrap();
                for b in &keys {
                    assert_eq!(b.open("t/x", &s).unwrap(), b"row");
                }
            }
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn key_file_is_created_once() {
        use std::os::unix::fs::PermissionsExt as _;
        let d = std::env::temp_dir().join(format!("sprig-bk-key-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let p = d.join("backup.key");
        let a = KeyFile::open_or_create(&p).unwrap();
        let b = KeyFile::open_or_create(&p).unwrap();
        assert_eq!(a.master, b.master);
        let mode = std::fs::metadata(&p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let _ = std::fs::remove_dir_all(&d);
    }
}
