//! Unit snapshots: a unit's keys at one applied index, exported and
//! ingested elsewhere.
//!
//! A unit is its tenant's key range plus its bookkeeping under the
//! reserved tenant (applied index, highest timestamp, XA prepare
//! records). Both are read through one store iterator, so they come from
//! one point in time; the applied index read there is the snapshot's
//! index, because the apply step writes a group's data and the index in
//! one batch.
//!
//! Two forms:
//! - **Files** ([`Engine::export_unit`], [`Engine::ingest_unit`]): on
//!   RocksDB, sorted SST files the target ingests without rewriting them,
//!   for large units; on the in-memory store, the stream format in a file.
//! - **A stream** ([`Engine::export_unit_to`], [`Engine::ingest_unit_from`]):
//!   `magic | (u32 key len | key | u32 value len | value)* | u32 0xFFFF_FFFF
//!   | u64 entries | u32 crc`, for replicating small units in one message.
//!
//! [`Engine::unit_checksum`] gives the span checksum both sides compare.
//!
//! **Parts** ([`UnitSnapshotPart`]): state kept beside the store that a
//! unit owns (its tenant's stream files) rides after the keys, in both
//! forms: `(u32 name len | name | (u32 chunk len | chunk)* | u32 0)* |
//! u32 0xFFFF_FFFF`, in the stream after its trailer, in a `parts.snap`
//! file beside the SST files. A part exports its state at or after the
//! snapshot's index; its ingest runs after the keys are in.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use sprig_common::{Result, SprigError};

use crate::Engine;
use crate::keys;
use crate::log::UnitId;
use crate::store::{Cf, IterOpts, StoreBatch, WalMode};

const MAGIC: &[u8; 8] = b"SPRIGUS1";
const END: u32 = u32::MAX;
/// The file of a file-form snapshot's parts.
const PARTS_FILE: &str = "parts.snap";
/// Chunk size of a part's bytes.
const CHUNK: usize = 1 << 20;

/// State a unit owns outside the store (a tenant's stream files), carried
/// by unit snapshots after the unit's keys.
pub trait UnitSnapshotPart: Send + Sync {
    /// The part's name, the same on every node.
    fn name(&self) -> &'static str;
    /// Writes the part's state of `unit` as of applied index `index` or
    /// later (entries up to the later point are then skipped when the
    /// unit's log delivers them again).
    ///
    /// # Errors
    /// The part's state can't be read, or the writer failed.
    fn export(&self, unit: UnitId, index: u64, out: &mut dyn Write) -> Result<()>;
    /// Replaces the part's state of `unit` with `input` (what [`export`]
    /// wrote). The unit's keys are already in, at applied index `index`.
    ///
    /// # Errors
    /// The bytes are malformed, or the part's files can't be written.
    ///
    /// [`export`]: UnitSnapshotPart::export
    fn ingest(&self, unit: UnitId, index: u64, input: &mut dyn Read) -> Result<()>;
    /// Drops the part's state of `unit`: this node's replica of the unit
    /// left (a later replica here starts from a snapshot). Nothing by
    /// default.
    fn forget(&self, unit: UnitId) {
        let _ = unit;
    }
    /// The part's bytes of a unit (what [`export`] wrote) moved to another
    /// tenant id, for a restore into another tenant (SE1675): `from` and
    /// `to` are the tenants. `None` leaves the part out of the restored
    /// unit. By default a part is left out: a part whose state names its
    /// tenant says how to move it, or the restored tenant starts without it.
    ///
    /// # Errors
    /// The bytes are malformed, or they belong to a tenant other than
    /// `from`.
    ///
    /// [`export`]: UnitSnapshotPart::export
    fn retenant(&self, bytes: &[u8], from: u64, to: u64) -> Result<Option<Vec<u8>>> {
        let _ = (bytes, from, to);
        Ok(None)
    }
    /// Whether the part's bytes hold records a restore must carry: a
    /// restore that can't carry parts is refused when one does (SE1675).
    /// False by default.
    fn holds_records(&self, bytes: &[u8]) -> bool {
        let _ = bytes;
        false
    }
    /// Writes the part's bytes of a unit into `unit` through `unit`'s own
    /// log, so every replica applies them (a restore into a tenant that
    /// exists, or onto a replicated node, SE1678): `true` once they are
    /// applied here, `false` when the part can't (the restore is refused if
    /// they hold records). Must be safe to run again after a crash.
    ///
    /// # Errors
    /// The bytes are malformed, the log refused a proposal (this node
    /// doesn't lead `unit`), or the result doesn't match the bytes.
    fn carry(&self, bytes: &[u8], unit: UnitId) -> Result<bool> {
        let _ = (bytes, unit);
        Ok(false)
    }
    /// Whether [`UnitSnapshotPart::carry`] can write this part's bytes (a
    /// restore checks before it writes anything). False by default.
    fn can_carry(&self) -> bool {
        false
    }
    /// Checks, before a restore writes anything, that carrying `bytes`
    /// (none: the backup has no records of this part for the unit) into
    /// `unit` on this node gives exactly the backup's records: what the
    /// unit holds already must be the same records at the same places
    /// (left by a restore that stopped half-way), or nothing. Fine by
    /// default.
    ///
    /// # Errors
    /// The unit holds records the backup doesn't, or the bytes are
    /// malformed.
    fn check_carry_target(&self, bytes: Option<&[u8]>, unit: UnitId) -> Result<()> {
        let _ = (bytes, unit);
        Ok(())
    }
}

/// A parts section (see the module docs) as `(name, bytes)` pairs, each
/// part's chunks joined. An empty section (a snapshot written before parts
/// existed) has none.
///
/// # Errors
/// The section is malformed.
pub fn split_parts(section: &[u8]) -> Result<Vec<(String, Vec<u8>)>> {
    let bad = || SprigError::internal("snapshot parts: malformed section");
    let mut out = Vec::new();
    let mut at = 0usize;
    let u32_at = |at: usize| -> Result<u32> {
        section
            .get(at..at + 4)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_be_bytes)
            .ok_or_else(bad)
    };
    if section.is_empty() {
        return Ok(out);
    }
    loop {
        let n = u32_at(at)?;
        at += 4;
        if n == END {
            return Ok(out);
        }
        let name = section.get(at..at + n as usize).ok_or_else(bad)?;
        at += n as usize;
        let name = String::from_utf8_lossy(name).into_owned();
        let mut bytes = Vec::new();
        loop {
            let c = u32_at(at)? as usize;
            at += 4;
            if c == 0 {
                break;
            }
            bytes.extend_from_slice(section.get(at..at + c).ok_or_else(bad)?);
            at += c;
        }
        out.push((name, bytes));
    }
}

/// The parts section of `parts` (the inverse of [`split_parts`]).
#[must_use]
pub fn join_parts(parts: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, bytes) in parts {
        out.extend_from_slice(&len32(name.len()).to_be_bytes());
        out.extend_from_slice(name.as_bytes());
        for c in bytes.chunks(CHUNK) {
            out.extend_from_slice(&len32(c.len()).to_be_bytes());
            out.extend_from_slice(c);
        }
        out.extend_from_slice(&0u32.to_be_bytes());
    }
    out.extend_from_slice(&END.to_be_bytes());
    out
}

/// A part's bytes from an ingested snapshot, kept until the part registers:
/// its name, the unit, the applied index and the bytes.
pub(crate) type PendingPart = (String, UnitId, u64, PartBytes);

/// Past this many bytes, a part kept for its registration goes to a file
/// instead of memory (a vector index's part can be gigabytes).
pub(crate) const SPOOL_PART_BYTES: usize = 64 << 20;

/// The bytes of a part left aside for its registration: in memory, or
/// spooled to a file under the engine's directory (deleted when dropped).
pub(crate) enum PartBytes {
    Mem(Vec<u8>),
    File(SpoolFile),
}

/// A spooled part's file; it goes when this is dropped.
pub(crate) struct SpoolFile {
    path: PathBuf,
}

impl Drop for SpoolFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl PartBytes {
    /// A reader over the bytes.
    fn reader(&self) -> std::io::Result<Box<dyn Read + '_>> {
        match self {
            PartBytes::Mem(v) => Ok(Box::new(v.as_slice())),
            PartBytes::File(f) => Ok(Box::new(std::io::BufReader::with_capacity(
                CHUNK,
                std::fs::File::open(&f.path)?,
            ))),
        }
    }
}

/// The folder a restore stages its SST files in; emptied when the engine
/// opens.
pub(crate) fn stage_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("snapshot-stage")
}

/// A staging directory, removed with whatever is left in it when dropped.
struct Staged(PathBuf);

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The folder spooled parts go to; emptied when the engine opens.
pub(crate) fn spool_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("snapshot-parts")
}

/// Reads `input` to its end: in memory up to [`SPOOL_PART_BYTES`], then
/// into a new file in `dir` (memory then holds one buffer, not the part).
fn spool(input: &mut dyn Read, dir: &Path, limit: usize) -> Result<PartBytes> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut mem = Vec::new();
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = match input.read(&mut buf) {
            Ok(0) => return Ok(PartBytes::Mem(mem)),
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io("read", e)),
        };
        mem.extend_from_slice(&buf[..n]);
        if mem.len() > limit {
            break;
        }
    }
    std::fs::create_dir_all(dir).map_err(|e| io("create the spool directory", e))?;
    let path = dir.join(format!(
        "part-{}-{}.spool",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let spooled = SpoolFile { path };
    let f = std::fs::File::create(&spooled.path).map_err(|e| io("create a spool file", e))?;
    let mut w = std::io::BufWriter::with_capacity(CHUNK, f);
    w.write_all(&mem).map_err(|e| io("write a spool file", e))?;
    drop(mem);
    std::io::copy(input, &mut w).map_err(|e| io("write a spool file", e))?;
    w.flush().map_err(|e| io("write a spool file", e))?;
    Ok(PartBytes::File(spooled))
}

/// Frames what a part writes as chunks.
struct Chunks<'a> {
    out: &'a mut dyn Write,
    buf: Vec<u8>,
}

impl Write for Chunks<'_> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(b);
        if self.buf.len() >= CHUNK {
            self.flush()?;
        }
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if !self.buf.is_empty() {
            self.out.write_all(&len32(self.buf.len()).to_be_bytes())?;
            self.out.write_all(&self.buf)?;
            self.buf.clear();
        }
        Ok(())
    }
}

/// Reads one part's chunks; at its end it reads nothing more.
struct Unchunk<'a> {
    input: &'a mut dyn Read,
    left: usize,
    done: bool,
}

impl Read for Unchunk<'_> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        while self.left == 0 {
            if self.done {
                return Ok(0);
            }
            let mut n = [0u8; 4];
            self.input.read_exact(&mut n)?;
            self.left = u32::from_be_bytes(n) as usize;
            if self.left == 0 {
                self.done = true;
            }
        }
        let k = b.len().min(self.left);
        let got = self.input.read(&mut b[..k])?;
        if got == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        self.left -= got;
        Ok(got)
    }
}

/// What an export wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitExport {
    /// The unit.
    pub unit: UnitId,
    /// Its applied index at the export.
    pub index: u64,
    /// Entries exported (data and bookkeeping).
    pub entries: u64,
    /// Bytes of keys and values.
    pub bytes: u64,
    /// The files written, in key order.
    pub files: Vec<PathBuf>,
    /// The span checksum of the unit's data at the export.
    pub checksum: SpanChecksum,
}

/// A checksum over a unit's data keys and values, in key order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SpanChecksum {
    /// Entries.
    pub entries: u64,
    /// Bytes of keys and values.
    pub bytes: u64,
    /// CRC-32 over every `u32 key len | key | u32 value len | value`.
    pub crc: u32,
}

impl SpanChecksum {
    fn add(&mut self, crc: &mut flate2::Crc, k: &[u8], v: &[u8]) {
        crc.update(&len32(k.len()).to_be_bytes());
        crc.update(k);
        crc.update(&len32(v.len()).to_be_bytes());
        crc.update(v);
        self.entries += 1;
        self.bytes += (k.len() + v.len()) as u64;
    }
}

fn len32(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

fn io(what: &str, e: std::io::Error) -> SprigError {
    SprigError::internal(format!("unit snapshot: {what}")).with_source(e)
}

fn bad(what: &str) -> SprigError {
    SprigError::internal(format!("unit snapshot: {what}"))
}

/// The key range of a unit's bookkeeping.
fn meta_range(unit: UnitId) -> Result<keys::KeyRange> {
    if unit == crate::engine::NODE_UNIT || unit.0 == keys::META_TENANT {
        return Err(bad("the node unit has no snapshot"));
    }
    let meta = keys::unit_meta_key(unit.0, b"");
    Ok(keys::KeyRange::prefix(&meta))
}

/// Deletes every range of `rs` in `b`.
fn clear_ranges(b: &mut StoreBatch, rs: &[keys::KeyRange]) {
    for r in rs {
        b.delete_range(Cf::Data, r.start.clone(), r.end.clone().unwrap_or_default());
    }
}

/// Called for each entry of a unit walk: (bookkeeping entry, key, value).
type Visit<'a> = dyn FnMut(bool, &[u8], &[u8]) -> Result<()> + 'a;

impl Engine {
    /// The key ranges of a unit's data (its own, and while it builds a
    /// split, its targets'), in key order, and the range of its
    /// bookkeeping.
    ///
    /// # Errors
    /// `unit` is the node unit.
    pub fn unit_ranges(&self, unit: UnitId) -> Result<(Vec<keys::KeyRange>, keys::KeyRange)> {
        let meta = meta_range(unit)?;
        let mut data = vec![crate::shards::unit_data_range(unit)];
        data.extend(self.shards().building_ranges(self.store().as_ref(), unit));
        data.sort_by(|a, b| a.start.cmp(&b.start));
        Ok((data, meta))
    }

    /// About how many bytes the unit's entries take in the store, writes
    /// not flushed yet included: what a snapshot of it would weigh. 0 for
    /// the node unit. The Raft log keeps up to this much for a lagging
    /// replica (SE2171).
    #[must_use]
    pub fn unit_bytes(&self, unit: UnitId) -> u64 {
        let Ok((datas, meta)) = self.unit_ranges(unit) else {
            return 0;
        };
        let store = self.store();
        datas
            .iter()
            .chain(std::iter::once(&meta))
            .map(|r| store.approx_size_all(Cf::Data, r))
            .sum()
    }

    /// Walks the unit's entries (data, then bookkeeping) from one point in
    /// time. Returns the applied index read at that point.
    fn walk_unit(&self, unit: UnitId, f: &mut Visit<'_>) -> Result<u64> {
        self.walk_unit_at(unit, &mut || {}, f)
    }

    /// [`Engine::walk_unit`], calling `fixed` once the walk's point in time
    /// is fixed (its store iterator exists), before anything is read.
    fn walk_unit_at(
        &self,
        unit: UnitId,
        fixed: &mut dyn FnMut(),
        f: &mut Visit<'_>,
    ) -> Result<u64> {
        let (datas, meta) = self.unit_ranges(unit)?;
        let store = self.store();
        let mut it = store.iter(
            Cf::Data,
            IterOpts {
                lower: datas.first().map(|d| d.start.clone()),
                ..IterOpts::default()
            },
        );
        fixed();
        for data in &datas {
            it.seek(&data.start);
            while it.valid() && data.contains(it.key()) {
                f(true, it.key(), it.value())?;
                it.next();
            }
        }
        let applied_key = keys::unit_meta_key(unit.0, b"applied");
        let mut applied = 0;
        it.seek(&meta.start);
        while it.valid() && meta.contains(it.key()) {
            if it.key() == applied_key.as_slice() {
                let b: [u8; 8] = it
                    .value()
                    .try_into()
                    .map_err(|_| bad("the applied index is corrupt"))?;
                applied = u64::from_be_bytes(b);
            }
            f(false, it.key(), it.value())?;
            it.next();
        }
        it.status()?.expect_ready()?;
        Ok(applied)
    }

    /// The span checksum of the unit's data (its tenant's range).
    ///
    /// # Errors
    /// The store failed, or `unit` is the node unit.
    pub fn unit_checksum(&self, unit: UnitId) -> Result<SpanChecksum> {
        let mut sum = SpanChecksum::default();
        let mut crc = flate2::Crc::new();
        self.walk_unit(unit, &mut |data, k, v| {
            if data {
                sum.add(&mut crc, k, v);
            }
            Ok(())
        })?;
        sum.crc = crc.sum();
        Ok(sum)
    }

    /// Writes the unit's state at its applied index as a stream (see the
    /// module docs). Returns the export's index and counts.
    ///
    /// # Errors
    /// The store or the writer failed.
    pub fn export_unit_to(&self, unit: UnitId, out: &mut dyn Write) -> Result<UnitExport> {
        self.export_unit_fixed(unit, &mut || {}, out)
    }

    /// [`Engine::export_unit_to`], calling `fixed` once the export's point
    /// in time is fixed, before it reads anything: a caller that keeps the
    /// unit from applying entries until then (a Raft group's lock) learns
    /// exactly which applied index the export holds, while the export
    /// itself runs on after the call returns (on a thread of its own).
    ///
    /// # Errors
    /// The store or the writer failed.
    pub fn export_unit_fixed(
        &self,
        unit: UnitId,
        fixed: &mut dyn FnMut(),
        out: &mut dyn Write,
    ) -> Result<UnitExport> {
        out.write_all(MAGIC).map_err(|e| io("write", e))?;
        let mut all = SpanChecksum::default();
        let mut all_crc = flate2::Crc::new();
        let mut sum = SpanChecksum::default();
        let mut crc = flate2::Crc::new();
        let index = self.walk_unit_at(unit, fixed, &mut |data, k, v| {
            out.write_all(&len32(k.len()).to_be_bytes())
                .and_then(|()| out.write_all(k))
                .and_then(|()| out.write_all(&len32(v.len()).to_be_bytes()))
                .and_then(|()| out.write_all(v))
                .map_err(|e| io("write", e))?;
            all.add(&mut all_crc, k, v);
            if data {
                sum.add(&mut crc, k, v);
            }
            Ok(())
        })?;
        out.write_all(&END.to_be_bytes())
            .and_then(|()| out.write_all(&all.entries.to_be_bytes()))
            .and_then(|()| out.write_all(&all_crc.sum().to_be_bytes()))
            .map_err(|e| io("write", e))?;
        self.export_parts(unit, index, out)?;
        sum.crc = crc.sum();
        Ok(UnitExport {
            unit,
            index,
            entries: all.entries,
            bytes: all.bytes,
            files: Vec::new(),
            checksum: sum,
        })
    }

    /// A unit's parts section (from its export) moved from tenant `from` to
    /// tenant `to` by each part's [`UnitSnapshotPart::retenant`]: what a
    /// restore into another tenant ingests (SE1675). A part that isn't
    /// registered here can't be moved, so the restore stops rather than
    /// lose it.
    ///
    /// # Errors
    /// The section is malformed, a part isn't registered on this engine,
    /// or a part refused its bytes.
    pub fn retenant_parts(&self, section: &[u8], from: u64, to: u64) -> Result<Vec<u8>> {
        self.retenant_parts_with(section, from, to, false)
    }

    /// [`Engine::retenant_parts`] for a restore's scratch engine, which
    /// runs only some parts: a part not registered on it is left out (the
    /// live engine's restore decides about it: the change log's part is
    /// left out of a restore into another tenant anyway).
    ///
    /// # Errors
    /// The section is malformed, or a part refused its bytes.
    pub fn retenant_known_parts(&self, section: &[u8], from: u64, to: u64) -> Result<Vec<u8>> {
        self.retenant_parts_with(section, from, to, true)
    }

    fn retenant_parts_with(
        &self,
        section: &[u8],
        from: u64,
        to: u64,
        skip_unknown: bool,
    ) -> Result<Vec<u8>> {
        if from == to || section.is_empty() {
            return Ok(section.to_vec());
        }
        let registered = self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut out = Vec::new();
        for (name, bytes) in split_parts(section)? {
            if skip_unknown && !registered.iter().any(|p| p.name() == name) {
                continue;
            }
            let p = registered
                .iter()
                .find(|p| p.name() == name)
                .ok_or_else(|| {
                    SprigError::internal(format!(
                        "the backup's '{name}' state can't be moved to tenant {to}: that part \
                     isn't running on this node"
                    ))
                })?;
            match p.retenant(&bytes, from, to)? {
                Some(b) => out.push((name, b)),
                None => {
                    tracing::info!(part = %name, from, to, "a snapshot part left out of a restore into another tenant");
                }
            }
        }
        Ok(join_parts(&out))
    }

    /// Checks that [`Engine::carry_parts`] can write a parts section into
    /// `unit`: every part holding records is registered here and can be
    /// carried, and what each part holds of `unit` already agrees with it
    /// ([`UnitSnapshotPart::check_carry_target`]).
    ///
    /// # Errors
    /// The section is malformed, names parts that can't be carried, or a
    /// part's target check failed.
    pub fn check_carry(&self, section: &[u8], unit: UnitId) -> Result<()> {
        let registered = self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let split = split_parts(section)?;
        for p in &registered {
            let bytes = split
                .iter()
                .find(|(name, _)| name == p.name())
                .map(|(_, b)| b.as_slice());
            p.check_carry_target(bytes, unit)?;
        }
        let stuck: Vec<String> = split
            .into_iter()
            .filter(
                |(name, bytes)| match registered.iter().find(|p| p.name() == name) {
                    Some(p) => !p.can_carry() && p.holds_records(bytes),
                    None => true,
                },
            )
            .map(|(name, _)| name)
            .collect();
        if stuck.is_empty() {
            return Ok(());
        }
        Err(SprigError::new(
            sprig_common::SprigCode::AdminRequestInvalid,
            format!(
                "the backup holds {} records, which a restore through the target's commit log \
                 can't carry on this node; restoring without them would lose data",
                stuck.join(" and ")
            ),
        ))
    }

    /// Writes a unit's parts section into `unit` through its log, part by
    /// part ([`UnitSnapshotPart::carry`]), for a restore through the log
    /// (SE1678). A part that holds records and can't be carried (or isn't
    /// registered here) stops it; one with no records that can't is left
    /// out.
    ///
    /// # Errors
    /// As above, or a part's carry failed.
    pub fn carry_parts(&self, section: &[u8], unit: UnitId) -> Result<()> {
        let registered = self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for (name, bytes) in split_parts(section)? {
            let p = registered.iter().find(|p| p.name() == name);
            let carried = match p {
                Some(p) => p.carry(&bytes, unit)?,
                None => false,
            };
            if !carried && p.is_none_or(|p| p.holds_records(&bytes)) {
                return Err(SprigError::internal(format!(
                    "the backup's '{name}' records can't be written through unit {}'s log on \
                     this node",
                    unit.0
                )));
            }
        }
        Ok(())
    }

    /// The names of the parts in a parts section that hold records
    /// ([`UnitSnapshotPart::holds_records`]); parts not registered here
    /// count as holding records.
    ///
    /// # Errors
    /// The section is malformed.
    pub fn parts_holding_records(&self, section: &[u8]) -> Result<Vec<String>> {
        let registered = self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        Ok(split_parts(section)?
            .into_iter()
            .filter(|(name, bytes)| {
                registered
                    .iter()
                    .find(|p| p.name() == name)
                    .is_none_or(|p| p.holds_records(bytes))
            })
            .map(|(name, _)| name)
            .collect())
    }

    /// Replaces the unit's state with a stream written by
    /// [`Engine::export_unit_to`]. The unit must hold nothing here yet
    /// (no keys, no log entries): a replica being created, or a move's
    /// target. Returns the snapshot's applied index.
    ///
    /// # Errors
    /// The stream is malformed or for another unit, the unit isn't empty
    /// here, or the store failed.
    pub fn ingest_unit_from(&self, unit: UnitId, input: &mut dyn Read) -> Result<u64> {
        self.check_empty(unit)?;
        self.load_stream(unit, input)
    }

    /// Replaces whatever the unit holds here with a stream written by
    /// [`Engine::export_unit_to`]: a replicated unit's follower restoring
    /// a snapshot (its log is the replication log's, not this node's).
    /// Returns the snapshot's applied index.
    ///
    /// # Errors
    /// The stream is malformed or for another unit, or the store failed.
    pub fn replace_unit_from(&self, unit: UnitId, input: &mut dyn Read) -> Result<u64> {
        let (mut rs, meta) = self.unit_ranges(unit)?;
        rs.push(meta);
        let mut clear = StoreBatch::new();
        clear_ranges(&mut clear, &rs);
        self.store().write(&clear, WalMode::Off)?;
        self.load_stream(unit, input)
    }

    /// [`Engine::replace_unit_from`], then the store flushed: the unit's
    /// new state survives a crash without its source (a large snapshot is
    /// read from a file that goes once it is in).
    ///
    /// # Errors
    /// As for [`Engine::replace_unit_from`]; the flush failed.
    ///
    /// On RocksDB the snapshot's entries are first written to SST files
    /// beside the store (no memtable, no write stall for the node's other
    /// work), then switched in with one ingest that also deletes what the
    /// unit held: until that moment the unit keeps its old state whole, and
    /// a restore that fails or stops before it (a damaged stream, a crash)
    /// leaves nothing of the new one.
    pub fn replace_unit_durably(&self, unit: UnitId, input: &mut dyn Read) -> Result<u64> {
        if let Some(rocks) = self.rocks() {
            let (rs, meta) = self.unit_ranges(unit)?;
            if rs
                .iter()
                .chain(std::iter::once(&meta))
                .all(|r| r.end.is_some())
            {
                return self.replace_unit_staged(rocks, unit, &rs, &meta, input);
            }
        }
        let index = self.replace_unit_from(unit, input)?;
        self.store().flush_all()?;
        Ok(index)
    }

    /// [`Engine::replace_unit_durably`] on RocksDB: staged SST files, one
    /// atomic ingest. `rs` and `meta` are the unit's ranges here, each
    /// bounded.
    fn replace_unit_staged(
        &self,
        rocks: &crate::store::RocksStore,
        unit: UnitId,
        rs: &[keys::KeyRange],
        meta: &keys::KeyRange,
        input: &mut dyn Read,
    ) -> Result<u64> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let tenant = keys::tenant_range(crate::shards::unit_tenant(unit));
        let dir = Staged(stage_dir(self.data_dir()).join(format!(
            "u{}-{}",
            unit.0,
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        )));
        let _ = std::fs::remove_dir_all(&dir.0);
        std::fs::create_dir_all(&dir.0).map_err(|e| io("create the staging directory", e))?;
        let mut magic = [0u8; 8];
        input.read_exact(&mut magic).map_err(|e| io("read", e))?;
        if &magic != MAGIC {
            return Err(bad("not a unit snapshot"));
        }
        let (data_path, meta_path) = (dir.0.join("data.sst"), dir.0.join("meta.sst"));
        // Each file deletes the unit's old entries in its ranges first;
        // those deletions never touch the file's own entries.
        let mut data = rocks.sst_sink(&data_path)?;
        for r in rs {
            data.delete_range(&r.start, r.end.as_deref().unwrap_or_default())?;
        }
        let mut metaw = rocks.sst_sink(&meta_path)?;
        metaw.delete_range(&meta.start, meta.end.as_deref().unwrap_or_default())?;
        let mut all = SpanChecksum::default();
        let mut crc = flate2::Crc::new();
        let mut u32b = [0u8; 4];
        let (mut k, mut v) = (Vec::new(), Vec::new());
        loop {
            input.read_exact(&mut u32b).map_err(|e| io("read", e))?;
            let kl = u32::from_be_bytes(u32b);
            if kl == END {
                break;
            }
            k.resize(kl as usize, 0);
            input.read_exact(&mut k).map_err(|e| io("read", e))?;
            input.read_exact(&mut u32b).map_err(|e| io("read", e))?;
            v.resize(u32::from_be_bytes(u32b) as usize, 0);
            input.read_exact(&mut v).map_err(|e| io("read", e))?;
            all.add(&mut crc, &k, &v);
            if meta.contains(&k) {
                metaw.put(&k, &v)?;
            } else if tenant.contains(&k) {
                data.put(&k, &v)?;
            } else {
                return Err(bad("an entry outside the unit"));
            }
        }
        let mut n = [0u8; 8];
        input.read_exact(&mut n).map_err(|e| io("read", e))?;
        input.read_exact(&mut u32b).map_err(|e| io("read", e))?;
        if u64::from_be_bytes(n) != all.entries || u32::from_be_bytes(u32b) != crc.sum() {
            // Nothing was switched in: the unit keeps what it held.
            return Err(bad("the snapshot's checksum doesn't match"));
        }
        data.finish()?;
        metaw.finish()?;
        // The switch: both files at once, or neither.
        rocks.ingest_sst(Cf::Data, &[data_path, meta_path])?;
        self.shards().load(self.store().as_ref(), Some(unit))?;
        let index = self.finish_ingest(unit)?;
        self.ingest_parts(unit, index, input)?;
        // What the parts wrote to the store meanwhile (their log floors)
        // goes to disk too: the store has no WAL, and a crash must not keep
        // the parts' files while losing the floors that go with them.
        self.store().flush_all()?;
        Ok(index)
    }

    fn load_stream(&self, unit: UnitId, input: &mut dyn Read) -> Result<u64> {
        let (mut rs, meta) = self.unit_ranges(unit)?;
        // A source in the middle of a split carries its targets' keys too:
        // every key of the unit's tenant is accepted.
        let tenant = keys::tenant_range(crate::shards::unit_tenant(unit));
        let mut magic = [0u8; 8];
        input.read_exact(&mut magic).map_err(|e| io("read", e))?;
        if &magic != MAGIC {
            return Err(bad("not a unit snapshot"));
        }
        let mut all = SpanChecksum::default();
        let mut crc = flate2::Crc::new();
        let mut batch = StoreBatch::new();
        let mut u32b = [0u8; 4];
        loop {
            input.read_exact(&mut u32b).map_err(|e| io("read", e))?;
            let kl = u32::from_be_bytes(u32b);
            if kl == END {
                break;
            }
            let mut k = vec![0; kl as usize];
            input.read_exact(&mut k).map_err(|e| io("read", e))?;
            input.read_exact(&mut u32b).map_err(|e| io("read", e))?;
            let mut v = vec![0; u32::from_be_bytes(u32b) as usize];
            input.read_exact(&mut v).map_err(|e| io("read", e))?;
            if !tenant.contains(&k) && !meta.contains(&k) {
                return Err(bad("an entry outside the unit"));
            }
            all.add(&mut crc, &k, &v);
            batch.put(Cf::Data, k, v);
            if batch.bytes() >= 4 << 20 {
                self.store().write(&batch, WalMode::Off)?;
                batch = StoreBatch::new();
            }
        }
        let mut n = [0u8; 8];
        input.read_exact(&mut n).map_err(|e| io("read", e))?;
        input.read_exact(&mut u32b).map_err(|e| io("read", e))?;
        if u64::from_be_bytes(n) != all.entries || u32::from_be_bytes(u32b) != crc.sum() {
            // Undo what was written: the unit was empty.
            let mut undo = StoreBatch::new();
            rs.extend(self.shards().building_ranges(self.store().as_ref(), unit));
            rs.push(meta);
            clear_ranges(&mut undo, &rs);
            self.store().write(&undo, WalMode::Off)?;
            return Err(bad("the snapshot's checksum doesn't match"));
        }
        self.store().write(&batch, WalMode::Off)?;
        self.shards().load(self.store().as_ref(), Some(unit))?;
        let index = self.finish_ingest(unit)?;
        self.ingest_parts(unit, index, input)?;
        Ok(index)
    }

    /// Tells every registered part, then every apply observer, that this
    /// node's replica of `unit` is gone (its keys were dropped): their state
    /// of it goes too. Bytes of the unit left aside for a part not
    /// registered yet are dropped.
    pub fn forget_unit_parts(&self, unit: UnitId) {
        self.pending_parts()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|(_, u, ..)| *u != unit);
        let parts = self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for p in parts {
            p.forget(unit);
        }
        // The apply observers' state of it (apply-time index files) goes
        // before its floors: an index still running could raise its floor
        // again after them.
        self.note_forgotten(unit);
        if let Err(e) = self.forget_log_floors_of(unit) {
            tracing::warn!(unit = unit.0, error = %e, "a departed unit's log floors weren't dropped");
        }
    }

    /// Registers a part unit snapshots carry.
    /// A snapshot ingested before the part registered left its bytes
    /// aside: they are ingested now, in the order they came.
    pub fn add_snapshot_part(&self, p: std::sync::Arc<dyn UnitSnapshotPart>) {
        let mut parts = self
            .snapshot_parts()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let waiting: Vec<PendingPart> = {
            let mut pending = self
                .pending_parts()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (mine, rest) = std::mem::take(&mut *pending)
                .into_iter()
                .partition(|(n, ..)| n == p.name());
            *pending = rest;
            mine
        };
        for (name, unit, index, bytes) in waiting {
            let ingested = bytes
                .reader()
                .map_err(|e| io("open a spooled part", e))
                .and_then(|mut r| p.ingest(unit, index, &mut r));
            if let Err(e) = ingested {
                tracing::error!(part = %name, unit = unit.0, error = %e, "a snapshot part left aside could not be ingested");
            }
        }
        parts.push(p);
    }

    /// Every registered part of `unit` as a parts section, at its applied
    /// index: what a restore's scratch engine rebuilt beside the store
    /// (SE1679).
    ///
    /// # Errors
    /// A part's state can't be read.
    pub fn unit_parts(&self, unit: UnitId) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.export_parts(unit, self.last_applied_of(unit), &mut out)?;
        Ok(out)
    }

    /// Whether any snapshot part is registered here.
    #[must_use]
    pub fn has_snapshot_parts(&self) -> bool {
        !self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }

    /// Writes every registered part of `unit` (see the module docs).
    fn export_parts(&self, unit: UnitId, index: u64, out: &mut dyn Write) -> Result<()> {
        let parts = self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for p in parts {
            let name = p.name().as_bytes();
            out.write_all(&len32(name.len()).to_be_bytes())
                .and_then(|()| out.write_all(name))
                .map_err(|e| io("write", e))?;
            let mut c = Chunks {
                out: &mut *out,
                buf: Vec::with_capacity(CHUNK),
            };
            p.export(unit, index, &mut c)?;
            c.flush().map_err(|e| io("write", e))?;
            out.write_all(&0u32.to_be_bytes())
                .map_err(|e| io("write", e))?;
        }
        out.write_all(&END.to_be_bytes())
            .map_err(|e| io("write", e))
    }

    /// Reads the parts after a snapshot's keys and hands each to the part
    /// registered under its name.
    fn ingest_parts(&self, unit: UnitId, index: u64, input: &mut dyn Read) -> Result<()> {
        let parts = self
            .snapshot_parts()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut u32b = [0u8; 4];
        let mut first = true;
        loop {
            match input.read_exact(&mut u32b) {
                // A snapshot written before parts existed ends here.
                Err(e) if first && e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                r => r.map_err(|e| io("read", e))?,
            }
            first = false;
            let n = u32::from_be_bytes(u32b);
            if n == END {
                return Ok(());
            }
            let mut name = vec![0; n as usize];
            input.read_exact(&mut name).map_err(|e| io("read", e))?;
            let name = String::from_utf8_lossy(&name).into_owned();
            let Some(p) = parts.iter().find(|p| p.name() == name) else {
                // Not registered yet (the stream log starts after the
                // engine opens): keep the bytes for its registration.
                let mut r = Unchunk {
                    input: &mut *input,
                    left: 0,
                    done: false,
                };
                let bytes = spool(&mut r, &spool_dir(self.data_dir()), SPOOL_PART_BYTES)?;
                let mut pending = self
                    .pending_parts()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                pending.retain(|(n, u, ..)| !(*n == name && *u == unit));
                pending.push((name, unit, index, bytes));
                continue;
            };
            let mut r = Unchunk {
                input: &mut *input,
                left: 0,
                done: false,
            };
            p.ingest(unit, index, &mut r)?;
            // Whatever the part didn't read of its own bytes.
            std::io::copy(&mut r, &mut std::io::sink()).map_err(|e| io("read", e))?;
        }
    }

    /// Exports the unit at its applied index into files in `dir` (created;
    /// it must be empty or missing). On RocksDB the data is sorted SST
    /// files of at most `file_bytes` each.
    ///
    /// # Errors
    /// The store or the file system failed.
    pub fn export_unit(&self, unit: UnitId, dir: &Path, file_bytes: u64) -> Result<UnitExport> {
        std::fs::create_dir_all(dir).map_err(|e| io("create the directory", e))?;
        let Some(rocks) = self.rocks() else {
            let path = dir.join("unit.snap");
            let f = std::fs::File::create(&path).map_err(|e| io("create", e))?;
            let mut w = std::io::BufWriter::new(f);
            let mut x = self.export_unit_to(unit, &mut w)?;
            w.flush().map_err(|e| io("write", e))?;
            x.files.push(path);
            return Ok(x);
        };
        let mut files = Vec::new();
        let mut buf: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut in_buf = 0u64;
        let mut all = SpanChecksum::default();
        let mut all_crc = flate2::Crc::new();
        let mut sum = SpanChecksum::default();
        let mut crc = flate2::Crc::new();
        let flush = |buf: &mut Vec<(Vec<u8>, Vec<u8>)>, files: &mut Vec<PathBuf>| -> Result<()> {
            if buf.is_empty() {
                return Ok(());
            }
            let path = dir.join(format!("{:06}.sst", files.len()));
            rocks.write_sst(&path, buf)?;
            files.push(path);
            buf.clear();
            Ok(())
        };
        let index = self.walk_unit(unit, &mut |data, k, v| {
            buf.push((k.to_vec(), v.to_vec()));
            in_buf += (k.len() + v.len()) as u64;
            if in_buf >= file_bytes {
                flush(&mut buf, &mut files)?;
                in_buf = 0;
            }
            all.add(&mut all_crc, k, v);
            if data {
                sum.add(&mut crc, k, v);
            }
            Ok(())
        })?;
        flush(&mut buf, &mut files)?;
        let parts = dir.join(PARTS_FILE);
        {
            let f = std::fs::File::create(&parts).map_err(|e| io("create", e))?;
            let mut w = std::io::BufWriter::new(f);
            self.export_parts(unit, index, &mut w)?;
            w.flush().map_err(|e| io("write", e))?;
        }
        files.push(parts);
        sum.crc = crc.sum();
        Ok(UnitExport {
            unit,
            index,
            entries: all.entries,
            bytes: all.bytes,
            files,
            checksum: sum,
        })
    }

    /// Ingests files written by [`Engine::export_unit`] (moved into the
    /// store on RocksDB). The unit must hold nothing here yet. Returns the
    /// snapshot's applied index.
    ///
    /// # Errors
    /// The unit isn't empty here, the files don't match the store kind, or
    /// the store failed.
    pub fn ingest_unit(&self, unit: UnitId, files: &[PathBuf]) -> Result<u64> {
        let Some(rocks) = self.rocks() else {
            self.check_empty(unit)?;
            let [path] = files else {
                return Err(bad("expected one snapshot file"));
            };
            let f = std::fs::File::open(path).map_err(|e| io("open", e))?;
            return self.ingest_unit_from(unit, &mut std::io::BufReader::new(f));
        };
        self.check_empty(unit)?;
        let (parts, ssts): (Vec<PathBuf>, Vec<PathBuf>) = files
            .iter()
            .cloned()
            .partition(|f| f.file_name().is_some_and(|n| n == PARTS_FILE));
        if !ssts.is_empty() {
            rocks.ingest_sst(Cf::Data, &ssts)?;
        }
        self.shards().load(self.store().as_ref(), Some(unit))?;
        let index = self.finish_ingest(unit)?;
        if let Some(p) = parts.first() {
            let f = std::fs::File::open(p).map_err(|e| io("open", e))?;
            self.ingest_parts(unit, index, &mut std::io::BufReader::new(f))?;
        }
        Ok(index)
    }

    /// Refuses a unit that already holds keys or log entries here.
    fn check_empty(&self, unit: UnitId) -> Result<()> {
        let (mut rs, meta) = self.unit_ranges(unit)?;
        rs.push(meta);
        for r in &rs {
            let mut it = self.store().iter(Cf::Data, IterOpts::range(r));
            it.seek(&r.start);
            if it.valid() {
                return Err(bad("the unit already holds data here"));
            }
            it.status()?.expect_ready()?;
        }
        if self.log().first_index(unit).is_some() || self.consensus().applied_index(unit) > 0 {
            return Err(bad("the unit already has a log here"));
        }
        Ok(())
    }

    /// After an ingest: the clock moves above the unit's versions, and the
    /// unit's log continues after the snapshot's index.
    fn finish_ingest(&self, unit: UnitId) -> Result<u64> {
        let read = |field: &[u8]| -> Result<u64> {
            match self
                .store()
                .get(
                    Cf::Data,
                    &keys::unit_meta_key(unit.0, field),
                    crate::store::ReadTier::All,
                )?
                .expect_ready()?
            {
                None => Ok(0),
                Some(b) => Ok(u64::from_be_bytes(
                    b.as_ref()
                        .try_into()
                        .map_err(|_| bad("bookkeeping is corrupt"))?,
                )),
            }
        };
        let index = read(b"applied")?;
        let max_ts = read(b"max_ts")?;
        self.txn_shared().observe(keys::Ts(max_ts));
        self.note_ingested(unit, index, max_ts);
        Ok(index)
    }
}

#[cfg(test)]
mod spool_tests {
    use super::*;

    #[test]
    fn a_large_part_goes_to_a_file_and_reads_back() {
        let dir = std::env::temp_dir().join(format!("sprig-spool-{}", std::process::id()));
        let data: Vec<u8> = (0..(3 * CHUNK + 17))
            .map(|i| u8::try_from(i % 251).unwrap_or(0))
            .collect();
        // Small: stays in memory.
        let small = spool(&mut &data[..100], &dir, 1024).unwrap();
        assert!(matches!(small, PartBytes::Mem(ref v) if v.len() == 100));
        // Above the limit: a file, read back whole.
        let big = spool(&mut data.as_slice(), &dir, CHUNK).unwrap();
        let path = match &big {
            PartBytes::File(f) => f.path.clone(),
            PartBytes::Mem(_) => panic!("expected a spooled file"),
        };
        let mut back = Vec::new();
        big.reader().unwrap().read_to_end(&mut back).unwrap();
        assert_eq!(back, data);
        drop(big);
        assert!(!path.exists(), "the spool file goes with its bytes");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod parts_tests {
    use super::*;

    #[test]
    fn a_parts_section_splits_and_joins() {
        let big: Vec<u8> = (0..(2 * CHUNK + 5))
            .map(|i| u8::try_from(i % 13).unwrap_or(0))
            .collect();
        let parts = vec![
            ("streams".to_owned(), big),
            ("changes".to_owned(), Vec::new()),
        ];
        let section = join_parts(&parts);
        assert_eq!(split_parts(&section).unwrap(), parts);
        assert!(split_parts(&[]).unwrap().is_empty());
        assert!(split_parts(&section[..section.len() - 2]).is_err());
    }
}
