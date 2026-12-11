//! Sealed files (SE2021): a 64-byte header, then the body as AES-256-CTR at
//! plaintext offsets under the file's own key.
//!
//! ```text
//! header (64):  "SPRENC1\0" | key id u64 BE | purpose u8 | 0 x7 | salt (16) | 0 x20
//!               | check u32 (the first 4 bytes of SHA-256 of the 60 before)
//! body:         byte i of the plaintext at file offset 64 + i, XORed with
//!               keystream byte i of AES-256-CTR under
//!               HKDF-SHA256(salt, data key, "sprigdb file v1")
//! ```
//!
//! Every read and write maps its offset by 64, so a format written at
//! offsets (raft-engine's log, segments, blobs, index blocks) keeps them.
//! There is no MAC: each format's own checksums catch damage, as with
//! RocksDB's encrypted environment. A file whose first bytes aren't a
//! header is plaintext (written before encryption, SE2024).

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt as _;
use std::sync::Arc;

use ring::hkdf;
use sprig_common::Result;

use super::ctr::Ctr;
use super::keyring::{DataKey, Keyring, Purpose};
use super::{err, fill_random};

/// The header's length: the body starts here.
pub const HEADER_LEN: u64 = 64;
/// [`HEADER_LEN`] as a buffer length.
pub(crate) const HEADER_BYTES: usize = 64;
const MAGIC: &[u8; 8] = b"SPRENC1\0";
const INFO: &[u8] = b"sprigdb file v1";

/// A sealed file's header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    /// The data key's id.
    pub key_id: u64,
    /// The data key's purpose ([`Purpose::code`]).
    pub purpose: u8,
    /// The file key's salt.
    pub salt: [u8; 16],
}

impl Header {
    /// The 64 bytes.
    #[must_use]
    pub fn encode(&self) -> [u8; 64] {
        let mut b = [0u8; 64];
        b[..8].copy_from_slice(MAGIC);
        b[8..16].copy_from_slice(&self.key_id.to_be_bytes());
        b[16] = self.purpose;
        b[24..40].copy_from_slice(&self.salt);
        let d = ring::digest::digest(&ring::digest::SHA256, &b[..60]);
        b[60..].copy_from_slice(&d.as_ref()[..4]);
        b
    }

    /// The header `b` starts with: `Ok(None)` when it doesn't start with
    /// the magic (a plaintext file).
    ///
    /// # Errors
    /// The magic is there but the header is damaged or cut short.
    pub fn decode(b: &[u8]) -> Result<Option<Header>> {
        if b.len() < MAGIC.len() || &b[..8] != MAGIC {
            return Ok(None);
        }
        if b.len() < 64 {
            return Err(err("a sealed file's header is cut short"));
        }
        let d = ring::digest::digest(&ring::digest::SHA256, &b[..60]);
        if b[60..64] != d.as_ref()[..4] {
            return Err(err("a sealed file's header is damaged"));
        }
        let mut id = [0u8; 8];
        id.copy_from_slice(&b[8..16]);
        let mut salt = [0u8; 16];
        salt.copy_from_slice(&b[24..40]);
        Ok(Some(Header {
            key_id: u64::from_be_bytes(id),
            purpose: b[16],
            salt,
        }))
    }
}

struct Len32;

impl hkdf::KeyType for Len32 {
    fn len(&self) -> usize {
        32
    }
}

/// One file's cipher.
#[derive(Clone)]
pub struct FileCipher {
    ctr: Ctr,
    header: Header,
}

impl std::fmt::Debug for FileCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileCipher")
            .field("key_id", &format_args!("{:016x}", self.header.key_id))
            .finish_non_exhaustive()
    }
}

impl FileCipher {
    /// A new file's cipher under `key`, with a fresh salt.
    ///
    /// # Errors
    /// No randomness.
    pub fn new(key: &DataKey) -> Result<Self> {
        let mut salt = [0u8; 16];
        fill_random(&mut salt)?;
        Self::with_header(
            key,
            Header {
                key_id: key.id(),
                purpose: key.purpose().code(),
                salt,
            },
        )
    }

    /// The cipher of a file with `header`, sealed with `key`.
    ///
    /// # Errors
    /// `key` isn't the header's key.
    pub fn with_header(key: &DataKey, header: Header) -> Result<Self> {
        if key.id() != header.key_id {
            return Err(err("a file's header names another key"));
        }
        let mut fk = [0u8; 32];
        hkdf::Salt::new(hkdf::HKDF_SHA256, &header.salt)
            .extract(key.secret().bytes())
            .expand(&[INFO], Len32)
            .and_then(|o| o.fill(&mut fk))
            .map_err(|_| err("derive a file key"))?;
        let ctr = Ctr::new(&fk);
        zeroize::Zeroize::zeroize(&mut fk);
        Ok(Self { ctr, header })
    }

    /// The cipher of the file whose header is `header_bytes`, with its key
    /// from `keyring`; `Ok(None)` for a plaintext file.
    ///
    /// # Errors
    /// A damaged header, or a key the keyring doesn't hold.
    pub fn from_header(keyring: &Keyring, header_bytes: &[u8]) -> Result<Option<Self>> {
        let Some(h) = Header::decode(header_bytes)? else {
            return Ok(None);
        };
        let key = keyring.by_id(h.key_id)?;
        Self::with_header(&key, h).map(Some)
    }

    /// The header to write at the file's start.
    #[must_use]
    pub fn header(&self) -> Header {
        self.header
    }

    /// Encrypts or decrypts `data`, found at plaintext `offset`.
    pub fn apply(&self, offset: u64, data: &mut [u8]) {
        self.ctr.apply(offset, data);
    }
}

pub(crate) fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// A file read and written at plaintext offsets: sealed or plaintext.
#[derive(Debug)]
pub struct SealedFile {
    file: File,
    cipher: Option<Arc<FileCipher>>,
}

impl SealedFile {
    /// Starts a new file on the empty `file`: sealed with `key` (its header
    /// written), or plaintext with `None`.
    ///
    /// # Errors
    /// The header can't be written.
    pub fn init(file: File, key: Option<&DataKey>) -> io::Result<Self> {
        let Some(key) = key else {
            return Ok(Self { file, cipher: None });
        };
        let c = FileCipher::new(key).map_err(io_err)?;
        file.write_all_at(&c.header().encode(), 0)?;
        Ok(Self {
            file,
            cipher: Some(Arc::new(c)),
        })
    }

    /// An existing file: sealed when it starts with a header (its key from
    /// `keyring`), else plaintext.
    ///
    /// # Errors
    /// A sealed file with no keyring (encryption off), a damaged header, or
    /// a key the keyring doesn't hold.
    pub fn attach(file: File, keyring: Option<&Keyring>) -> io::Result<Self> {
        let mut head = [0u8; HEADER_BYTES];
        let n = read_up_to(&file, &mut head, 0)?;
        let cipher = match Header::decode(&head[..n]).map_err(io_err)? {
            None => None,
            Some(h) => {
                let Some(k) = keyring else {
                    return Err(io_err(
                        "encryption: a sealed file, but encryption is off in this process",
                    ));
                };
                let key = k.by_id(h.key_id).map_err(io_err)?;
                Some(Arc::new(FileCipher::with_header(&key, h).map_err(io_err)?))
            }
        };
        Ok(Self { file, cipher })
    }

    /// An existing file sealed with `key` (or plaintext, without a
    /// header): for files whose key isn't in a keyring (the process's
    /// temporary key, SE2028).
    ///
    /// # Errors
    /// A header naming another key, or a damaged one.
    pub fn attach_with_key(file: File, key: &DataKey) -> io::Result<Self> {
        let mut head = [0u8; HEADER_BYTES];
        let n = read_up_to(&file, &mut head, 0)?;
        let cipher = match Header::decode(&head[..n]).map_err(io_err)? {
            None => None,
            Some(h) => Some(Arc::new(FileCipher::with_header(key, h).map_err(io_err)?)),
        };
        Ok(Self { file, cipher })
    }

    /// [`SealedFile::attach`], except that an empty file, or one holding
    /// only part of a header (a creation a crash cut short), starts over as
    /// a new file sealed for `purpose` when `keyring` is given. A short
    /// plaintext file (not the header's magic) stays plaintext.
    ///
    /// # Errors
    /// As [`SealedFile::attach`] and [`SealedFile::init`].
    pub fn attach_or_init(
        file: File,
        keyring: Option<&Keyring>,
        purpose: Purpose,
    ) -> io::Result<Self> {
        if let Some(k) = keyring {
            let mut head = [0u8; HEADER_BYTES];
            let n = read_up_to(&file, &mut head, 0)?;
            if cut_short_header(&head[..n]) {
                file.set_len(0)?;
                let key = k.writer_key(purpose).map_err(io_err)?;
                return Self::init(file, Some(&key));
            }
        }
        Self::attach(file, keyring)
    }

    /// Whether the file is sealed.
    #[must_use]
    pub fn sealed(&self) -> bool {
        self.cipher.is_some()
    }

    /// The file's cipher, when sealed.
    #[must_use]
    pub fn cipher(&self) -> Option<&Arc<FileCipher>> {
        self.cipher.as_ref()
    }

    /// Where the body starts in the file.
    #[must_use]
    pub fn base(&self) -> u64 {
        if self.cipher.is_some() { HEADER_LEN } else { 0 }
    }

    /// The underlying file (sync, metadata).
    #[must_use]
    pub fn file(&self) -> &File {
        &self.file
    }

    /// Reads at plaintext `offset`; returns the bytes read.
    ///
    /// # Errors
    /// The read failed.
    pub fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let n = self.file.read_at(buf, offset + self.base())?;
        if let Some(c) = &self.cipher {
            c.apply(offset, &mut buf[..n]);
        }
        Ok(n)
    }

    /// Fills `buf` from plaintext `offset`.
    ///
    /// # Errors
    /// The read failed or the file ends first.
    pub fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.file.read_exact_at(buf, offset + self.base())?;
        if let Some(c) = &self.cipher {
            c.apply(offset, buf);
        }
        Ok(())
    }

    /// Writes all of `buf` at plaintext `offset`.
    ///
    /// # Errors
    /// The write failed.
    pub fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        match &self.cipher {
            None => self.file.write_all_at(buf, offset),
            Some(c) => {
                let mut b = buf.to_vec();
                c.apply(offset, &mut b);
                self.file.write_all_at(&b, offset + HEADER_LEN)
            }
        }
    }

    /// The plaintext length.
    ///
    /// # Errors
    /// The file's metadata can't be read.
    pub fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len().saturating_sub(self.base()))
    }

    /// Whether the body is empty.
    ///
    /// # Errors
    /// The file's metadata can't be read.
    pub fn is_empty(&self) -> io::Result<bool> {
        self.len().map(|n| n == 0)
    }

    /// Cuts or extends the body to `len` plaintext bytes.
    ///
    /// # Errors
    /// The file can't be resized.
    pub fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len + self.base())
    }

    /// A cursor at plaintext `pos`, for `Read`, `Write` and `Seek` users.
    #[must_use]
    pub fn at(&self, pos: u64) -> At<'_> {
        At { f: self, pos }
    }
}

/// Whether `first` (a file's first bytes, all of them when the file is
/// shorter than a header) is an empty file or a header a crash cut short.
#[must_use]
pub fn cut_short_header(first: &[u8]) -> bool {
    first.len() < HEADER_BYTES && MAGIC.starts_with(&first[..first.len().min(MAGIC.len())])
}

/// Reads plaintext `offset..` of a sealed `file` into `buf`, except that a
/// whole 16-byte block that is all zeros on disk reads as zeros: room a
/// writer filled with zeros ahead of its appends (raft-engine's
/// preallocation, pooled files) reads as it does in a plaintext file
/// instead of as keystream. A ciphertext block is all zeros with
/// probability 2^-128. Returns the bytes read (short at the end of the
/// file).
///
/// # Errors
/// The read failed.
pub fn read_holes_at(
    file: &File,
    cipher: &FileCipher,
    buf: &mut [u8],
    offset: u64,
) -> io::Result<usize> {
    if buf.is_empty() {
        return Ok(0);
    }
    let start = offset & !15;
    let pre = usize::try_from(offset - start).unwrap_or(0);
    let end = (offset + buf.len() as u64).div_ceil(16) * 16;
    let mut tmp = vec![0u8; usize::try_from(end - start).unwrap_or(0)];
    let n = read_up_to(file, &mut tmp, start + HEADER_LEN)?;
    if n <= pre {
        return Ok(0);
    }
    for (i, b) in tmp[..n].chunks_mut(16).enumerate() {
        if b.len() == 16 && b.iter().all(|x| *x == 0) {
            continue;
        }
        cipher.apply(start + 16 * i as u64, b);
    }
    let got = (n - pre).min(buf.len());
    buf[..got].copy_from_slice(&tmp[pre..pre + got]);
    Ok(got)
}

pub(crate) fn read_up_to(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match file.read_at(&mut buf[n..], offset + n as u64) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// A position in a [`SealedFile`].
#[derive(Debug)]
pub struct At<'a> {
    f: &'a SealedFile,
    pos: u64,
}

impl Read for At<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.f.read_at(buf, self.pos)?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl Write for At<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.f.write_all_at(buf, self.pos)?;
        self.pos += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for At<'_> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let new = match to {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
            SeekFrom::End(d) => self.f.len()?.checked_add_signed(d),
        };
        self.pos = new.ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(self.pos)
    }
}

/// A [`SealedFile`] with a position of its own, for `Read`, `Write` and
/// `Seek` users that own their file (a `BufReader` over it, a writer kept
/// in a struct).
#[derive(Debug)]
pub struct Cursor {
    f: SealedFile,
    pos: u64,
}

impl SealedFile {
    /// This file as a [`Cursor`] at plaintext `pos`.
    #[must_use]
    pub fn into_cursor(self, pos: u64) -> Cursor {
        Cursor { f: self, pos }
    }

    /// Opens the file at `path` for reading: sealed when it starts with a
    /// header (its key from `keyring`), else plaintext.
    ///
    /// # Errors
    /// As [`File::open`] and [`SealedFile::attach`].
    pub fn open(path: &std::path::Path, keyring: Option<&Keyring>) -> io::Result<Self> {
        Self::attach(File::open(path)?, keyring)
    }

    /// Creates (or truncates) the file at `path` for writing and reading,
    /// sealed for `purpose` when `keyring` is given.
    ///
    /// # Errors
    /// As [`File::create`] and [`SealedFile::init`].
    pub fn create(
        path: &std::path::Path,
        keyring: Option<&Keyring>,
        purpose: Purpose,
    ) -> io::Result<Self> {
        let f = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        let key = match keyring {
            Some(k) => Some(k.writer_key(purpose).map_err(io_err)?),
            None => None,
        };
        Self::init(f, key.as_deref())
    }
}

impl Cursor {
    /// The file.
    #[must_use]
    pub fn get_ref(&self) -> &SealedFile {
        &self.f
    }

    /// The position.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.pos
    }
}

impl Read for Cursor {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.f.read_at(buf, self.pos)?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl Write for Cursor {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.f.write_all_at(buf, self.pos)?;
        self.pos += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for Cursor {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.pos = self.f.at(self.pos).seek(to)?;
        Ok(self.pos)
    }
}
