//! The docs pack: every chunk of a release's documentation, with its
//! keyword terms and embedding, in one reproducible file.
//!
//! # File format
//!
//! Little-endian. A string is a `u16` byte length and UTF-8 bytes.
//!
//! ```text
//! magic "SPRIGDOC" | format u16 = 1 | version str | model id str
//! | model sha256 [32] | chunk count u32
//! | chunks: one CBOR map each, ordered by chunk_id
//! | sha256 of everything before [32]
//! ```
//!
//! Each chunk map has, in this order: `chunk_id` (bytes, 16), `version`,
//! `page`, `title`, `heading_path` (text), `audience` (array of text),
//! `text`, `tokens` (unsigned), `terms` (array of text), `embedding`
//! (bytes: [`DIM`] IEEE half-precision values, little-endian) and `seq`
//! (unsigned: the chunk's position in its page, from 1).
//!
//! **Formats.** Format 2 added `seq`. Format 1 packs (no `seq`) are still
//! read, their chunks with `seq` 0: their order within a page is unknown.
//!
//! The same pages, chunking and model give the same bytes: pages are read
//! in path order, chunking is fixed, embeddings are computed in `f32` and
//! rounded to `f16`, and chunks are written in `chunk_id` order.

use std::collections::HashMap;

use half::f16;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::chunk::{self, PATH_SEP};
use crate::page::Page;

/// The first bytes of every pack.
pub const MAGIC: &[u8; 8] = b"SPRIGDOC";
/// The format this crate writes. It reads this one and every older one
/// down to [`OLDEST_FORMAT`].
pub const FORMAT: u16 = 2;
/// The oldest format this crate reads.
pub const OLDEST_FORMAT: u16 = 1;
/// Embedding dimensions.
pub const DIM: usize = 384;

/// One chunk of the documentation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Chunk {
    /// [`chunk_id`] of the version, page and heading path.
    #[serde(with = "bytes16")]
    pub chunk_id: [u8; 16],
    /// The release, such as `0.9.0`.
    pub version: String,
    /// The page's path under `docs/`.
    pub page: String,
    /// The page's title.
    pub title: String,
    /// The headings above the chunk, joined with `" > "`.
    pub heading_path: String,
    /// The page's audiences.
    pub audience: Vec<String>,
    /// The chunk's Markdown.
    pub text: String,
    /// The estimated token count ([`chunk::estimate_tokens`]).
    pub tokens: u16,
    /// The exact identifiers in the text ([`chunk::terms`]).
    pub terms: Vec<String>,
    /// The normalised embedding of [`Chunk::embedding_input`], [`DIM`]
    /// values (empty until embedded).
    #[serde(with = "f16_bytes")]
    pub embedding: Vec<f16>,
    /// The chunk's position in its page, from 1; 0 when unknown (a chunk
    /// read from a format 1 pack). Last in the map.
    #[serde(default)]
    pub seq: u16,
}

impl Chunk {
    /// The text the embedding is computed from: the heading path, a blank
    /// line, then the chunk.
    #[must_use]
    pub fn embedding_input(&self) -> String {
        format!("{}\n\n{}", self.heading_path, self.text)
    }

    /// The embedding as `f32` values.
    #[must_use]
    pub fn embedding_f32(&self) -> Vec<f32> {
        self.embedding.iter().map(|x| x.to_f32()).collect()
    }

    /// Stores `v` (computed in `f32`), rounded to `f16`.
    pub fn set_embedding(&mut self, v: &[f32]) {
        self.embedding = v.iter().map(|&x| f16::from_f32(x)).collect();
    }
}

/// The id of a chunk: the first 16 bytes of SHA-256 over the version, the
/// page and the heading path, separated by zero bytes. When several chunks
/// of a page share a heading path (a long section's pieces), the second and
/// later ones also hash their position: a zero byte and the decimal index
/// (`1`, `2`, ...).
#[must_use]
pub fn chunk_id(version: &str, page: &str, heading_path: &str, occurrence: usize) -> [u8; 16] {
    let mut h = Sha256::new();
    h.update(version.as_bytes());
    h.update([0]);
    h.update(page.as_bytes());
    h.update([0]);
    h.update(heading_path.as_bytes());
    if occurrence > 0 {
        h.update([0]);
        h.update(occurrence.to_string().as_bytes());
    }
    let d = h.finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&d[..16]);
    id
}

/// Cuts every page into chunks with their ids, terms, token counts and
/// positions, in page order then position (embeddings left empty).
#[must_use]
pub fn chunk_pages(version: &str, pages: &[Page]) -> Vec<Chunk> {
    let mut out = Vec::new();
    for page in pages {
        let mut seen: HashMap<String, usize> = HashMap::new();
        for (i, c) in chunk::chunk_page(page).into_iter().enumerate() {
            let heading_path = c.heading_path.join(PATH_SEP);
            let n = seen.entry(heading_path.clone()).or_insert(0);
            let id = chunk_id(version, &page.path, &heading_path, *n);
            *n += 1;
            out.push(Chunk {
                chunk_id: id,
                version: version.to_owned(),
                page: page.path.clone(),
                title: page.title.clone(),
                heading_path,
                audience: page.audience.clone(),
                terms: chunk::terms(&c.text),
                tokens: u16::try_from(c.tokens).unwrap_or(u16::MAX),
                text: c.text,
                embedding: Vec::new(),
                seq: u16::try_from(i + 1).unwrap_or(u16::MAX),
            });
        }
    }
    out
}

/// A pack, read or about to be written.
#[derive(Debug, Clone, PartialEq)]
pub struct Pack {
    /// The release the docs describe.
    pub version: String,
    /// The embedding model's name.
    pub model_id: String,
    /// A digest of the embedding model's files.
    pub model_sha256: [u8; 32],
    /// The chunks, ordered by `chunk_id`.
    pub chunks: Vec<Chunk>,
}

/// Why a pack can't be written or read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PackError {
    /// The file is shorter than its header and trailer.
    #[error("the pack is truncated")]
    Truncated,
    /// The file doesn't start with [`MAGIC`].
    #[error("not a docs pack")]
    BadMagic,
    /// A format this build doesn't read (or write).
    #[error(
        "pack format {0} is not supported (this build reads formats {OLDEST_FORMAT} to {FORMAT})"
    )]
    Format(u16),
    /// The trailing SHA-256 doesn't match the contents: the file was
    /// changed or damaged.
    #[error("the pack's checksum doesn't match its contents")]
    Checksum,
    /// The contents don't decode, or break a rule of the format.
    #[error("invalid pack: {0}")]
    Invalid(String),
}

impl Pack {
    /// The pack's bytes, in [`FORMAT`]. Chunks are sorted by `chunk_id`
    /// first.
    ///
    /// # Errors
    ///
    /// Two chunks share an id, a chunk's embedding doesn't have [`DIM`]
    /// values, or a string is too long for the header.
    pub fn to_bytes(&self) -> Result<Vec<u8>, PackError> {
        self.to_bytes_as(FORMAT)
    }

    /// The pack's bytes in `format`: format 1 leaves the positions out,
    /// as a release before format 2 wrote it (for tests of older packs).
    ///
    /// # Errors
    ///
    /// [`PackError::Format`] for a format outside [`OLDEST_FORMAT`] to
    /// [`FORMAT`]; otherwise as [`Pack::to_bytes`].
    pub fn to_bytes_as(&self, format: u16) -> Result<Vec<u8>, PackError> {
        if !(OLDEST_FORMAT..=FORMAT).contains(&format) {
            return Err(PackError::Format(format));
        }
        let mut chunks: Vec<&Chunk> = self.chunks.iter().collect();
        chunks.sort_by_key(|c| c.chunk_id);
        if let Some(w) = chunks.windows(2).find(|w| w[0].chunk_id == w[1].chunk_id) {
            return Err(PackError::Invalid(format!(
                "two chunks have the id {} ({} and {})",
                hex(&w[0].chunk_id),
                w[0].heading_path,
                w[1].heading_path
            )));
        }
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&format.to_le_bytes());
        put_str(&mut out, &self.version)?;
        put_str(&mut out, &self.model_id)?;
        out.extend_from_slice(&self.model_sha256);
        let count = u32::try_from(chunks.len())
            .map_err(|_| PackError::Invalid("too many chunks".into()))?;
        out.extend_from_slice(&count.to_le_bytes());
        for c in chunks {
            if c.embedding.len() != DIM {
                return Err(PackError::Invalid(format!(
                    "{} > {}: embedding has {} values, expected {DIM}",
                    c.page,
                    c.heading_path,
                    c.embedding.len()
                )));
            }
            if format >= 2 {
                ciborium::into_writer(c, &mut out)
                    .map_err(|e| PackError::Invalid(e.to_string()))?;
            } else {
                let mut v = ciborium::Value::serialized(c)
                    .map_err(|e| PackError::Invalid(e.to_string()))?;
                if let ciborium::Value::Map(m) = &mut v {
                    m.retain(|(k, _)| k.as_text() != Some("seq"));
                }
                ciborium::into_writer(&v, &mut out)
                    .map_err(|e| PackError::Invalid(e.to_string()))?;
            }
        }
        let digest = Sha256::digest(&out);
        out.extend_from_slice(&digest);
        Ok(out)
    }

    /// Reads and verifies a pack: the trailing checksum first, then the
    /// header, every chunk, their order and their embeddings' size.
    ///
    /// # Errors
    ///
    /// See [`PackError`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, PackError> {
        if bytes.len() < MAGIC.len() + 2 + 32 {
            return Err(PackError::Truncated);
        }
        if &bytes[..8] != MAGIC {
            return Err(PackError::BadMagic);
        }
        let (body, trailer) = bytes.split_at(bytes.len() - 32);
        if Sha256::digest(body).as_slice() != trailer {
            return Err(PackError::Checksum);
        }
        let mut r = &body[8..];
        let format = u16::from_le_bytes(take::<2>(&mut r)?);
        if !(OLDEST_FORMAT..=FORMAT).contains(&format) {
            return Err(PackError::Format(format));
        }
        let version = get_str(&mut r)?;
        let model_id = get_str(&mut r)?;
        let model_sha256 = take::<32>(&mut r)?;
        let count = u32::from_le_bytes(take::<4>(&mut r)?);
        let mut chunks = Vec::with_capacity(usize::try_from(count).unwrap_or(0).min(1 << 16));
        for i in 0..count {
            let mut c: Chunk = ciborium::from_reader(&mut r)
                .map_err(|e| PackError::Invalid(format!("chunk {i}: {e}")))?;
            if format < 2 {
                c.seq = 0;
            }
            if c.embedding.len() != DIM {
                return Err(PackError::Invalid(format!(
                    "chunk {i}: embedding has {} values",
                    c.embedding.len()
                )));
            }
            // A NaN or infinite value would rank the chunk first (or last)
            // for every query; the contents digest doesn't cover
            // embeddings, so they are checked here.
            if let Some(j) = c.embedding.iter().position(|v| !v.is_finite()) {
                return Err(PackError::Invalid(format!(
                    "chunk {i}: embedding value {j} isn't a finite number"
                )));
            }
            if chunks
                .last()
                .is_some_and(|p: &Chunk| p.chunk_id >= c.chunk_id)
            {
                return Err(PackError::Invalid(format!(
                    "chunk {i} is out of chunk_id order"
                )));
            }
            chunks.push(c);
        }
        if !r.is_empty() {
            return Err(PackError::Invalid(format!(
                "{} bytes after the last chunk",
                r.len()
            )));
        }
        Ok(Self {
            version,
            model_id,
            model_sha256,
            chunks,
        })
    }
}

impl Pack {
    /// The SHA-256 of the pack without its embeddings ([`content_sha256`]).
    #[must_use]
    pub fn content_sha256(&self) -> [u8; 32] {
        content_sha256(
            &self.version,
            &self.model_id,
            &self.model_sha256,
            &self.chunks,
        )
    }
}

/// The SHA-256 of a pack without its embeddings: the version, the model's
/// id and digest, and every chunk (in `chunk_id` order) with its embedding
/// left out. The pages and the model's identity give it without running
/// the model, so a test can tell that `docs/` changed since
/// `docs/pack.sha256` was written. It is also the same for two builds of
/// one pack on machines whose floating point rounds a few embedding values
/// differently.
#[must_use]
pub fn content_sha256(
    version: &str,
    model_id: &str,
    model_sha256: &[u8; 32],
    chunks: &[Chunk],
) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"SPRIGDOC-content\0");
    for s in [version, model_id] {
        h.update((s.len() as u64).to_le_bytes());
        h.update(s.as_bytes());
    }
    h.update(model_sha256);
    let mut sorted: Vec<&Chunk> = chunks.iter().collect();
    sorted.sort_by_key(|c| c.chunk_id);
    h.update((sorted.len() as u64).to_le_bytes());
    let mut buf = Vec::new();
    for c in sorted {
        let bare = Chunk {
            embedding: Vec::new(),
            ..c.clone()
        };
        buf.clear();
        // Writing CBOR into a Vec doesn't fail.
        let _ = ciborium::into_writer(&bare, &mut buf);
        h.update((buf.len() as u64).to_le_bytes());
        h.update(&buf);
    }
    h.finalize().into()
}

/// The docs pack this binary was built for: `docs/pack.sha256` at build
/// time (see `build.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pinned {
    /// The release the pack describes (empty when unknown).
    pub version: &'static str,
    /// The trailing SHA-256 of a pack built from these docs, when one was.
    pub sha256: Option<[u8; 32]>,
    /// [`content_sha256`] and the model's digest: any pack with these
    /// contents and this model is this build's pack, whichever machine
    /// built it.
    pub content: Option<([u8; 32], [u8; 32])>,
}

/// Lower-case or upper-case hexadecimal of 32 bytes.
#[must_use]
pub fn parse_hex32(s: &str) -> Option<[u8; 32]> {
    let b = s.as_bytes();
    if b.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, pair) in b.chunks_exact(2).enumerate() {
        let d = |c: u8| char::from(c).to_digit(16);
        out[i] = u8::try_from(d(pair[0])? * 16 + d(pair[1])?).ok()?;
    }
    Some(out)
}

/// The pack compiled into this binary, if any: none when the build had
/// no `docs/pack.sha256` (or `SPRIG_DOCS_PACK_SHA256=none`).
#[must_use]
pub fn pinned() -> Option<Pinned> {
    let p = Pinned {
        version: env!("SPRIG_DOCS_PIN_VERSION"),
        sha256: parse_hex32(env!("SPRIG_DOCS_PIN_PACK")),
        content: parse_hex32(env!("SPRIG_DOCS_PIN_CONTENT"))
            .zip(parse_hex32(env!("SPRIG_DOCS_PIN_MODEL_SHA256"))),
    };
    (p.sha256.is_some() || p.content.is_some()).then_some(p)
}

/// How a pack compares with the one a binary was built for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PinCheck {
    /// It is the pack the binary was built for, byte for byte.
    Match,
    /// Its bytes differ, but its contents (pages, chunks, version) and its
    /// model are the ones the binary was built for: the same pack built on
    /// another machine, whose floating point rounds a few embedding values
    /// differently.
    SameContent,
    /// The binary has no pack compiled in: any good pack is served.
    Unpinned,
    /// Another pack than the one the binary was built for: other
    /// contents, or another model.
    Mismatch,
}

/// Compares a pack (its trailing SHA-256, its model's digest, and its
/// [`content_sha256`], computed only when the bytes differ) with `pin`.
#[must_use]
pub fn check_pin(
    pin: Option<&Pinned>,
    sha256: &[u8; 32],
    model_sha256: &[u8; 32],
    content: impl FnOnce() -> [u8; 32],
) -> PinCheck {
    match pin {
        None => PinCheck::Unpinned,
        Some(p) if p.sha256 == Some(*sha256) => PinCheck::Match,
        Some(p) => match p.content {
            Some((c, m)) if m == *model_sha256 && c == content() => PinCheck::SameContent,
            _ => PinCheck::Mismatch,
        },
    }
}

/// What [`admit`] compares: a pack's release, its trailing SHA-256 and its
/// model's digest.
#[derive(Debug, Clone, Copy)]
pub struct PackFacts<'a> {
    /// The release the pack describes.
    pub version: &'a str,
    /// Its trailing SHA-256 ([`pack_sha256`]).
    pub sha256: &'a [u8; 32],
    /// Its model's digest.
    pub model_sha256: &'a [u8; 32],
}

/// How a pack that may be served compares with the one the binary was
/// built for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admitted {
    /// It is that pack: its bytes, or (`same_bytes` false) its contents
    /// and model built on another machine.
    Verified {
        /// Byte for byte the pinned pack.
        same_bytes: bool,
    },
    /// The binary has no pack compiled in: any good pack is served.
    Unpinned,
    /// Another pack, served because `docs.pack_mismatch` allows it. The
    /// reader logs it as `docs.pack.unverified`.
    Mismatched(Mismatch),
}

/// A pack that isn't the one the binary was built for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    /// The pack's release.
    pub version: String,
    /// Its trailing SHA-256, in hexadecimal.
    pub sha256: String,
    /// Its [`content_sha256`], in hexadecimal.
    pub contents: String,
    /// The release the binary was built for.
    pub expected_version: String,
    /// The contents digest the binary was built for, in hexadecimal
    /// (`unknown` when only a pack hash was compiled in).
    pub expected_contents: String,
}

impl Mismatch {
    /// The refusal's message for this pack, read from `path`: for the log
    /// and for 39989.
    #[must_use]
    pub fn refusal(&self, path: &std::path::Path) -> String {
        format!(
            "the docs pack {} (release {}, SHA-256 {}, contents {}) isn't the one this build \
             was made for (release {}, contents {}); install the pack built with this release, \
             or set docs.pack_mismatch = serve",
            path.display(),
            self.version,
            self.sha256,
            self.contents,
            self.expected_version,
            self.expected_contents
        )
    }
}

/// Whether a pack read from `path` may be served, given the pack this
/// binary was built for (`pin`, normally [`pinned`]) and whether a
/// mismatch is refused (`refuse`: `docs.pack_mismatch`, see
/// [`crate::settings::refuses_mismatch`]). `content` gives the pack's
/// [`content_sha256`]; it runs only when the bytes aren't the pinned ones.
///
/// Every reader of the local pack (a gateway's docs index, a controller's
/// docs search and upgrade check) decides with this one function.
///
/// # Errors
/// The refusal's message ([`Mismatch::refusal`]): another pack, and
/// `refuse` on.
pub fn admit(
    path: &std::path::Path,
    facts: PackFacts<'_>,
    content: impl Fn() -> [u8; 32],
    pin: Option<&Pinned>,
    refuse: bool,
) -> Result<Admitted, String> {
    match check_pin(pin, facts.sha256, facts.model_sha256, &content) {
        PinCheck::Match => Ok(Admitted::Verified { same_bytes: true }),
        PinCheck::SameContent => Ok(Admitted::Verified { same_bytes: false }),
        PinCheck::Unpinned => Ok(Admitted::Unpinned),
        PinCheck::Mismatch => {
            let m = Mismatch {
                version: facts.version.to_owned(),
                sha256: hex(facts.sha256),
                contents: hex(&content()),
                expected_version: pin.map_or("", |p| p.version).to_owned(),
                expected_contents: pin
                    .and_then(|p| p.content)
                    .map_or_else(|| "unknown".to_owned(), |(c, _)| hex(&c)),
            };
            if refuse {
                Err(m.refusal(path))
            } else {
                Ok(Admitted::Mismatched(m))
            }
        }
    }
}

/// The SHA-256 a pack ends with: the hash of everything before it.
#[must_use]
pub fn pack_sha256(bytes: &[u8]) -> Option<[u8; 32]> {
    let t = bytes.get(bytes.len().checked_sub(32)?..)?;
    t.try_into().ok()
}

/// Lower-case hexadecimal.
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

fn put_str(out: &mut Vec<u8>, s: &str) -> Result<(), PackError> {
    let n = u16::try_from(s.len())
        .map_err(|_| PackError::Invalid(format!("header string too long: {s:.40}")))?;
    out.extend_from_slice(&n.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn take<const N: usize>(r: &mut &[u8]) -> Result<[u8; N], PackError> {
    if r.len() < N {
        return Err(PackError::Truncated);
    }
    let (a, b) = r.split_at(N);
    *r = b;
    a.try_into().map_err(|_| PackError::Truncated)
}

fn get_str(r: &mut &[u8]) -> Result<String, PackError> {
    let n = usize::from(u16::from_le_bytes(take::<2>(r)?));
    if r.len() < n {
        return Err(PackError::Truncated);
    }
    let (a, b) = r.split_at(n);
    *r = b;
    String::from_utf8(a.to_vec())
        .map_err(|_| PackError::Invalid("header string isn't UTF-8".into()))
}

/// A byte-string visitor shared by the two serde helpers below.
struct BytesVisitor;

impl serde::de::Visitor<'_> for BytesVisitor {
    type Value = Vec<u8>;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a byte string")
    }
    fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Vec<u8>, E> {
        Ok(v.to_vec())
    }
    fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Vec<u8>, E> {
        Ok(v)
    }
}

/// `[u8; 16]` as a CBOR byte string.
mod bytes16 {
    use serde::{Deserializer, Serializer, de::Error as _};

    pub(super) fn serialize<S: Serializer>(v: &[u8; 16], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(v)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[u8; 16], D::Error> {
        let v = d.deserialize_bytes(super::BytesVisitor)?;
        v.try_into()
            .map_err(|v: Vec<u8>| D::Error::invalid_length(v.len(), &"16 bytes"))
    }
}

/// `Vec<f16>` as a CBOR byte string of little-endian halves.
mod f16_bytes {
    use half::f16;
    use serde::{Deserializer, Serializer, de::Error as _};

    pub(super) fn serialize<S: Serializer>(v: &[f16], s: S) -> Result<S::Ok, S::Error> {
        let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
        s.serialize_bytes(&bytes)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<f16>, D::Error> {
        let v = d.deserialize_bytes(super::BytesVisitor)?;
        if v.len() % 2 != 0 {
            return Err(D::Error::invalid_length(
                v.len(),
                &"an even number of bytes",
            ));
        }
        Ok(v.chunks_exact(2)
            .map(|b| f16::from_le_bytes([b[0], b[1]]))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Pack {
        let page = crate::page::parse_page(
            "guides/x.md",
            "---\ntitle: X\naudience: [user]\n---\n\n# X\n\nIntro about 39134 and `auto_index.mode`.\n\n## A\n\nText of A.\n",
        )
        .expect("page");
        let mut chunks = chunk_pages("1.2.3", &[page]);
        for (i, c) in chunks.iter_mut().enumerate() {
            #[allow(clippy::cast_precision_loss)]
            let v: Vec<f32> = (0..DIM).map(|j| ((i + j) as f32).sin()).collect();
            c.set_embedding(&v);
        }
        Pack {
            version: "1.2.3".into(),
            model_id: "test/model".into(),
            model_sha256: [7; 32],
            chunks,
        }
    }

    #[test]
    fn round_trips() {
        let mut p = sample();
        let bytes = p.to_bytes().expect("write");
        assert_eq!(&bytes[..8], MAGIC);
        let back = Pack::from_bytes(&bytes).expect("read");
        p.chunks.sort_by_key(|c| c.chunk_id);
        assert_eq!(back, p);
        assert_eq!(back.to_bytes().expect("write"), bytes);
        assert_eq!(
            pack_sha256(&bytes).map(|h| h.to_vec()),
            Some(bytes[bytes.len() - 32..].to_vec())
        );
    }

    #[test]
    fn detects_tampering() {
        let bytes = sample().to_bytes().expect("write");
        // Any changed byte breaks the checksum.
        for i in [0, 9, 40, bytes.len() / 2, bytes.len() - 40, bytes.len() - 1] {
            let mut b = bytes.clone();
            b[i] ^= 0x20;
            let e = Pack::from_bytes(&b).expect_err("tampered");
            assert!(
                matches!(e, PackError::Checksum | PackError::BadMagic),
                "byte {i}: {e}"
            );
        }
        assert_eq!(Pack::from_bytes(&bytes[..20]), Err(PackError::Truncated));
        assert_eq!(
            Pack::from_bytes(&bytes[..bytes.len() - 1]),
            Err(PackError::Checksum)
        );
        // A consistent checksum over a bad body is still refused.
        let mut b = bytes[..bytes.len() - 32].to_vec();
        b[8] = 3;
        let d = Sha256::digest(&b);
        b.extend_from_slice(&d);
        assert_eq!(Pack::from_bytes(&b), Err(PackError::Format(3)));
    }

    #[test]
    fn chunks_know_their_place_and_old_packs_still_read() {
        let p = sample();
        // In page order, from 1.
        let seqs: Vec<u16> = p.chunks.iter().map(|c| c.seq).collect();
        assert_eq!(
            seqs,
            (1..=u16::try_from(p.chunks.len()).unwrap()).collect::<Vec<_>>()
        );
        let v2 = p.to_bytes().expect("write");
        assert_eq!(u16::from_le_bytes([v2[8], v2[9]]), 2);
        // Format 1: no positions written; read back with seq 0.
        let v1 = p.to_bytes_as(1).expect("write v1");
        assert_eq!(u16::from_le_bytes([v1[8], v1[9]]), 1);
        assert!(v1.len() < v2.len());
        let back = Pack::from_bytes(&v1).expect("read v1");
        assert!(back.chunks.iter().all(|c| c.seq == 0));
        let mut want = p.clone();
        want.chunks.sort_by_key(|c| c.chunk_id);
        for c in &mut want.chunks {
            c.seq = 0;
        }
        assert_eq!(back, want);
        assert_eq!(p.to_bytes_as(3), Err(PackError::Format(3)));
        assert_eq!(p.to_bytes_as(0), Err(PackError::Format(0)));
    }

    #[test]
    fn refuses_bad_embeddings_and_duplicate_ids() {
        let mut p = sample();
        p.chunks[0].embedding.pop();
        assert!(p.to_bytes().is_err());
        let mut p = sample();
        let c = p.chunks[0].clone();
        p.chunks.push(c);
        assert!(p.to_bytes().is_err());
    }

    #[test]
    fn chunk_ids_are_deterministic() {
        let a = chunk_id("0.9.0", "guides/a.md", "A > B", 0);
        assert_eq!(a, chunk_id("0.9.0", "guides/a.md", "A > B", 0));
        assert_eq!(hex(&a).len(), 32);
        assert_ne!(a, chunk_id("0.9.1", "guides/a.md", "A > B", 0));
        assert_ne!(a, chunk_id("0.9.0", "guides/b.md", "A > B", 0));
        assert_ne!(a, chunk_id("0.9.0", "guides/a.md", "A > B", 1));
        // The separators keep fields apart: "a" + "b/c" is not "a/b" + "c".
        assert_ne!(chunk_id("v", "a", "b/c", 0), chunk_id("v", "a/b", "c", 0));
        let ids: Vec<_> = sample().chunks.iter().map(|c| c.chunk_id).collect();
        let again: Vec<_> = sample().chunks.iter().map(|c| c.chunk_id).collect();
        assert_eq!(ids, again);
        // Fixed, so a change to the hashing is noticed.
        assert_eq!(
            hex(&chunk_id("0.9.0", "guides/a.md", "A > B", 0)),
            hex(&{
                let d = Sha256::digest(b"0.9.0\0guides/a.md\0A > B");
                let mut x = [0u8; 16];
                x.copy_from_slice(&d[..16]);
                x
            })
        );
    }

    #[test]
    fn the_content_digest_leaves_the_embeddings_out() {
        let a = sample();
        let d = a.content_sha256();
        assert_eq!(d, sample().content_sha256());
        // Other embeddings, and another chunk order: the same contents.
        let mut b = a.clone();
        for c in &mut b.chunks {
            c.set_embedding(&vec![0.5; DIM]);
        }
        b.chunks.reverse();
        assert_eq!(b.content_sha256(), d);
        assert_ne!(b.to_bytes().unwrap(), a.to_bytes().unwrap());
        // A changed text, version or model is another content.
        let mut c = a.clone();
        c.chunks[0].text.push('!');
        assert_ne!(c.content_sha256(), d);
        let mut c = a.clone();
        c.version = "1.2.4".into();
        assert_ne!(c.content_sha256(), d);
        let mut c = a.clone();
        c.model_sha256 = [8; 32];
        assert_ne!(c.content_sha256(), d);
    }

    #[test]
    fn a_pack_is_checked_against_the_pinned_hash() {
        let p = sample();
        let bytes = p.to_bytes().unwrap();
        let sha = pack_sha256(&bytes).unwrap();
        let content = p.content_sha256();
        let pin = Pinned {
            version: "1.2.3",
            sha256: Some(sha),
            content: Some((content, p.model_sha256)),
        };
        let same = || content;
        assert_eq!(
            check_pin(Some(&pin), &sha, &p.model_sha256, same),
            PinCheck::Match
        );
        // Other bytes: the same contents and model (another machine's
        // build), or another pack.
        let other = [1u8; 32];
        assert_eq!(
            check_pin(Some(&pin), &other, &p.model_sha256, same),
            PinCheck::SameContent
        );
        assert_eq!(
            check_pin(Some(&pin), &other, &p.model_sha256, || [2; 32]),
            PinCheck::Mismatch
        );
        assert_eq!(
            check_pin(Some(&pin), &other, &[9; 32], same),
            PinCheck::Mismatch
        );
        let bytes_only = Pinned {
            content: None,
            ..pin
        };
        assert_eq!(
            check_pin(Some(&bytes_only), &other, &p.model_sha256, same),
            PinCheck::Mismatch
        );
        // No pack recorded (the docs changed since one was built): the
        // contents and model decide.
        let contents_only = Pinned {
            sha256: None,
            ..pin
        };
        assert_eq!(
            check_pin(Some(&contents_only), &sha, &p.model_sha256, same),
            PinCheck::SameContent
        );
        assert_eq!(
            check_pin(Some(&contents_only), &sha, &p.model_sha256, || [3; 32]),
            PinCheck::Mismatch
        );
        // No pack compiled in (a build without docs/pack.sha256).
        assert_eq!(
            check_pin(None, &sha, &p.model_sha256, same),
            PinCheck::Unpinned
        );
        // Hexadecimal both ways.
        assert_eq!(parse_hex32(&hex(&sha)), Some(sha));
        assert_eq!(parse_hex32(&hex(&sha).to_uppercase()), Some(sha));
        assert_eq!(parse_hex32("ab"), None);
        assert_eq!(parse_hex32(&"g".repeat(64)), None);
        // What this build compiled in reads back as a pin, or as none.
        let compiled = env!("SPRIG_DOCS_PIN_CONTENT");
        assert_eq!(pinned().is_some(), !compiled.is_empty());
    }

    #[test]
    fn a_pack_with_a_non_finite_embedding_is_refused() {
        for bad in [f16::NAN, f16::INFINITY, f16::NEG_INFINITY] {
            let mut p = sample();
            p.chunks[0].embedding[5] = bad;
            let bytes = p.to_bytes().unwrap();
            let e = Pack::from_bytes(&bytes).unwrap_err();
            assert!(
                matches!(&e, PackError::Invalid(m) if m.contains("value 5 isn't a finite number")),
                "{e}"
            );
        }
    }

    #[test]
    fn admit_serves_the_pinned_pack_and_refuses_or_flags_another() {
        let p = sample();
        let bytes = p.to_bytes().unwrap();
        let sha = pack_sha256(&bytes).unwrap();
        let content = p.content_sha256();
        let path = std::path::Path::new("/x/sprig-docs-1.2.3.pack");
        let facts = PackFacts {
            version: &p.version,
            sha256: &sha,
            model_sha256: &p.model_sha256,
        };
        let this = Pinned {
            version: "1.2.3",
            sha256: Some(sha),
            content: None,
        };
        // The pinned pack, whatever docs.pack_mismatch says.
        for refuse in [true, false] {
            assert_eq!(
                admit(path, facts, || content, Some(&this), refuse),
                Ok(Admitted::Verified { same_bytes: true })
            );
        }
        // Its pages and model built elsewhere (other bytes).
        let elsewhere = Pinned {
            sha256: Some([9; 32]),
            content: Some((content, p.model_sha256)),
            ..this
        };
        assert_eq!(
            admit(path, facts, || content, Some(&elsewhere), true),
            Ok(Admitted::Verified { same_bytes: false })
        );
        // Another pack: refused with both digests and the fix, or served
        // flagged.
        let other = Pinned {
            sha256: Some([9; 32]),
            content: Some(([8; 32], p.model_sha256)),
            ..this
        };
        let why = admit(path, facts, || content, Some(&other), true).unwrap_err();
        assert!(why.contains(&hex(&sha)), "{why}");
        assert!(why.contains(&hex(&content)), "{why}");
        assert!(why.contains(&"08".repeat(32)), "{why}");
        assert!(why.contains("/x/sprig-docs-1.2.3.pack"), "{why}");
        assert!(why.contains("docs.pack_mismatch = serve"), "{why}");
        let Ok(Admitted::Mismatched(m)) = admit(path, facts, || content, Some(&other), false)
        else {
            panic!("served flagged");
        };
        assert_eq!(m.refusal(path), why);
        assert_eq!(
            (m.expected_version.as_str(), m.version.as_str()),
            ("1.2.3", p.version.as_str())
        );
        // Only a pack hash compiled in: the expected contents are unknown.
        let Err(why) = admit(
            path,
            facts,
            || content,
            Some(&Pinned {
                sha256: Some([9; 32]),
                ..this
            }),
            true,
        ) else {
            panic!("refused");
        };
        assert!(why.contains("contents unknown"), "{why}");
        // No pack compiled in.
        assert_eq!(
            admit(path, facts, || [1; 32], None, true),
            Ok(Admitted::Unpinned)
        );
    }
}
