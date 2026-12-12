#![allow(clippy::many_single_char_names)]

use std::sync::Arc;

use super::*;

fn unhex16(s: &str) -> [u8; 16] {
    unhex(s).unwrap().try_into().unwrap()
}

fn tmpdir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("sprig-crypt-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn kek(b: u8) -> Arc<dyn KeyProvider> {
    Arc::new(LocalKek::from_secret(&Secret::new([b; 32]), "test").unwrap())
}

/// NIST SP 800-38A, F.5.5 CTR-AES256.Encrypt.
#[test]
fn ctr_matches_the_nist_vectors() {
    let key: [u8; 32] = unhex("603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4")
        .unwrap()
        .try_into()
        .unwrap();
    let iv = unhex16("f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff");
    let plain = unhex(concat!(
        "6bc1bee22e409f96e93d7e117393172a",
        "ae2d8a571e03ac9c9eb76fac45af8e51",
        "30c81c46a35ce411e5fbc1191a0a52ef",
        "f69f2445df4f9b17ad2b417be66c3710"
    ))
    .unwrap();
    let want = concat!(
        "601ec313775789a5b7a7f504bbf3d228",
        "f443e3ca4d62b59aca84e990cacaf5c5",
        "2b0930daa23de94ce87017ba2d84988d",
        "dfc9c58db67aada613c2dd08457941a6"
    );
    let c = Ctr::with_iv(&key, iv);
    let mut b = plain.clone();
    c.apply(0, &mut b);
    assert_eq!(hex(&b), want);
    // Any split at any offset gives the same bytes.
    for cut in [1usize, 7, 15, 16, 17, 33, 63] {
        let mut b = plain.clone();
        let (x, y) = b.split_at_mut(cut);
        c.apply(0, x);
        c.apply(cut as u64, y);
        assert_eq!(hex(&b), want, "cut at {cut}");
    }
}

#[test]
fn ctr_is_the_same_in_pieces_as_in_one_call_past_a_batch() {
    let c = Ctr::new(&[7; 32]);
    let data: Vec<u8> = (0..5000u32).map(|i| (i * 31 % 251) as u8).collect();
    let mut whole = data.clone();
    c.apply(3, &mut whole);
    let mut pieces = data.clone();
    let mut at = 0;
    for len in [1usize, 5, 16, 511, 512, 513, 1000, 2442] {
        let end = (at + len).min(pieces.len());
        c.apply(3 + at as u64, &mut pieces[at..end]);
        at = end;
    }
    assert_eq!(at, data.len());
    assert_eq!(whole, pieces);
    assert_ne!(whole, data);
    c.apply(3, &mut whole);
    assert_eq!(whole, data);
}

#[test]
fn a_wrapped_key_opens_only_with_its_kek_and_context() {
    let a = kek(1);
    let b = kek(2);
    let k = Secret::new([9; 32]);
    let w = a.wrap(b"ctx", &k).unwrap();
    assert_eq!(w.len(), provider::WRAPPED_LEN);
    assert_eq!(a.unwrap(b"ctx", &w).unwrap().bytes(), k.bytes());
    assert!(a.unwrap(b"other", &w).is_err());
    assert!(b.unwrap(b"ctx", &w).is_err());
    let mut bad = w.clone();
    bad[20] ^= 1;
    assert!(a.unwrap(b"ctx", &bad).is_err());
    // Two wraps of one key differ (fresh nonces).
    assert_ne!(a.wrap(b"ctx", &k).unwrap(), w);
    // Nothing secret in the debug forms.
    assert_eq!(format!("{k:?}"), "Secret(..)");
    assert!(!format!("{a:?}").contains("0909"));
}

#[test]
fn the_keyring_stores_wrapped_keys_and_reopens_them() {
    let d = tmpdir("ring");
    let r = Keyring::open(&d, kek(1)).unwrap();
    let n = r.writer_key(Purpose::Node).unwrap();
    let t5 = r.writer_key(Purpose::Tenant(5)).unwrap();
    assert_eq!(r.writer_key(Purpose::Node).unwrap().id(), n.id());
    assert_ne!(n.id(), t5.id());
    let text = std::fs::read_to_string(d.join(keyring::KEYRING_NAME)).unwrap();
    assert!(
        !text.contains(&hex(n.secret().bytes())),
        "a key stored in clear"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(d.join(keyring::KEYRING_NAME))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    // Reopened: the same keys.
    let r2 = Keyring::open(&d, kek(1)).unwrap();
    assert_eq!(
        r2.by_id(n.id()).unwrap().secret().bytes(),
        n.secret().bytes()
    );
    assert_eq!(r2.writer_key(Purpose::Tenant(5)).unwrap().id(), t5.id());
    // Another KEK: refused, by name.
    let e = Keyring::open(&d, kek(2)).unwrap_err().to_string();
    assert!(e.contains("wrapped by the key-encryption key"), "{e}");
    // Rotation: a newer key seals, the old one still reads.
    let t5b = r2.rotate(Purpose::Tenant(5)).unwrap();
    assert_eq!(r2.writer_key(Purpose::Tenant(5)).unwrap().id(), t5b);
    assert!(r2.by_id(t5.id()).is_ok());
    // Re-wrap under a new KEK, then the old KEK no longer opens it.
    r2.rewrap(kek(3)).unwrap();
    assert!(Keyring::open(&d, kek(1)).is_err());
    let r3 = Keyring::open(&d, kek(3)).unwrap();
    assert_eq!(
        r3.by_id(n.id()).unwrap().secret().bytes(),
        n.secret().bytes()
    );
    // Shredding: the tenant's keys go, the node key stays.
    assert_eq!(r3.forget_tenant(5).unwrap(), 2);
    assert!(r3.by_id(t5.id()).is_err());
    let r4 = Keyring::open(&d, kek(3)).unwrap();
    assert!(r4.by_id(t5.id()).is_err());
    assert!(r4.by_id(n.id()).is_ok());
    // The temporary key is never stored.
    let tmp = r4.writer_key(Purpose::Temp).unwrap();
    assert!(r4.by_id(tmp.id()).is_ok());
    assert!(Keyring::open(&d, kek(3)).unwrap().by_id(tmp.id()).is_err());
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_crash_while_the_keyring_is_written_leaves_the_old_one() {
    let d = tmpdir("ringcrash");
    let r = Keyring::open(&d, kek(1)).unwrap();
    let n = r.writer_key(Purpose::Node).unwrap();
    // A half-written replacement beside it, as a crash before the rename leaves.
    std::fs::write(d.join("keyring.new"), b"sprigdb keyring v1\nkek garbage").unwrap();
    let r2 = Keyring::open(&d, kek(1)).unwrap();
    assert!(r2.by_id(n.id()).is_ok());
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_sealed_file_reads_and_writes_at_plaintext_offsets_and_hides_its_bytes() {
    let d = tmpdir("file");
    let r = Keyring::open(&d, kek(1)).unwrap();
    let marker = b"MARKER-encrest-0123456789abcdefXYZ";
    let p = d.join("f");
    let f = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&p)
        .unwrap();
    let key = r.writer_key(Purpose::Tenant(7)).unwrap();
    let sf = SealedFile::init(f, Some(&key)).unwrap();
    assert!(sf.sealed());
    let mut plain = Vec::new();
    for i in 0..200u32 {
        plain.extend_from_slice(marker);
        plain.extend_from_slice(&i.to_be_bytes());
    }
    // Written out of order, in odd pieces.
    let mid = 1000;
    sf.write_all_at(&plain[mid..], mid as u64).unwrap();
    sf.write_all_at(&plain[..mid], 0).unwrap();
    assert_eq!(sf.len().unwrap(), plain.len() as u64);
    let raw = std::fs::read(&p).unwrap();
    assert_eq!(raw.len() as u64, plain.len() as u64 + HEADER_LEN);
    assert!(!contains(&raw, &marker[..16]), "plaintext on disk");
    // Reopened: the same plaintext at any offset.
    let f2 = std::fs::File::open(&p).unwrap();
    let sf2 = SealedFile::attach(f2, Some(&r)).unwrap();
    let mut b = vec![0u8; 333];
    sf2.read_exact_at(&mut b, 77).unwrap();
    assert_eq!(&b[..], &plain[77..77 + 333]);
    let mut all = Vec::new();
    std::io::Read::read_to_end(&mut sf2.at(0), &mut all).unwrap();
    assert_eq!(all, plain);
    // Without a keyring the sealed file is refused; another node's keyring
    // doesn't hold the key.
    assert!(SealedFile::attach(std::fs::File::open(&p).unwrap(), None).is_err());
    let other = Keyring::in_memory(kek(1)).unwrap();
    assert!(SealedFile::attach(std::fs::File::open(&p).unwrap(), Some(&other)).is_err());
    // Truncate keeps the header.
    sf.set_len(10).unwrap();
    assert_eq!(std::fs::metadata(&p).unwrap().len(), HEADER_LEN + 10);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_plain_file_still_reads_and_a_short_one_starts_over_sealed() {
    let d = tmpdir("plain");
    let r = Keyring::open(&d, kek(1)).unwrap();
    let p = d.join("old");
    std::fs::write(&p, b"written before encryption").unwrap();
    let sf = SealedFile::attach(std::fs::File::open(&p).unwrap(), Some(&r)).unwrap();
    assert!(!sf.sealed());
    let mut b = vec![0u8; 7];
    sf.read_exact_at(&mut b, 8).unwrap();
    assert_eq!(&b, b"before ");
    // An empty file (a creation a crash cut short) starts over sealed.
    let q = d.join("short");
    std::fs::write(&q, b"SPRE").unwrap();
    let f = std::fs::File::options()
        .read(true)
        .write(true)
        .open(&q)
        .unwrap();
    let sf = SealedFile::attach_or_init(f, Some(&r), Purpose::Node).unwrap();
    assert!(sf.sealed());
    assert_eq!(sf.len().unwrap(), 0);
    // A damaged header is an error, not plaintext.
    let mut raw = std::fs::read(&q).unwrap();
    raw[30] ^= 1;
    std::fs::write(&q, &raw).unwrap();
    assert!(SealedFile::attach(std::fs::File::open(&q).unwrap(), Some(&r)).is_err());
    let _ = std::fs::remove_dir_all(&d);
}

/// A paged header (SE2070): the body starts on a page, the header says
/// so, and a reader finds the base from the header alone. A file written
/// again keeps its older bytes past the header page, and reads them as
/// noise under the new key.
#[test]
fn a_paged_header_starts_the_body_on_a_page() {
    let d = tmpdir("paged");
    let r = Keyring::open(&d, kek(1)).unwrap();
    let p = d.join("f");
    let open = || {
        std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&p)
            .unwrap()
    };
    let key = r.writer_key(Purpose::Node).unwrap();
    let sf = SealedFile::init_paged(open(), Some(&key), 1).unwrap();
    assert_eq!(sf.base(), PAGE_LEN);
    let marker = b"MARKER-paged-0123456789abcdef-XYZ";
    sf.write_all_at(marker, 0).unwrap();
    let raw = std::fs::read(&p).unwrap();
    assert_eq!(raw.len() as u64, PAGE_LEN + marker.len() as u64);
    assert_eq!(raw[17], 1, "the header names one page");
    assert!(raw[64..4096].iter().all(|b| *b == 0), "zeros to the page");
    assert!(!contains(&raw, &marker[..16]));
    let again = SealedFile::open(&p, Some(&r)).unwrap();
    assert_eq!(again.base(), PAGE_LEN);
    let mut b = vec![0u8; marker.len()];
    again.read_exact_at(&mut b, 0).unwrap();
    assert_eq!(&b, marker);
    assert_eq!(again.len().unwrap(), marker.len() as u64);
    // Written again over the same file: a new salt, the old body is noise.
    let sf = SealedFile::init_paged(open(), Some(&key), 1).unwrap();
    let mut b = vec![0u8; marker.len()];
    sf.read_exact_at(&mut b, 0).unwrap();
    assert_ne!(&b, marker);
    // A header without pages starts the body at 64, as before.
    let h = Header::decode(
        &SealedFile::init(open(), Some(&key))
            .unwrap()
            .cipher()
            .unwrap()
            .header()
            .encode(),
    )
    .unwrap()
    .unwrap();
    assert_eq!((h.pages, h.base()), (0, HEADER_LEN));
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn two_files_under_one_key_have_different_keystreams() {
    let r = Keyring::in_memory(kek(1)).unwrap();
    let k = r.writer_key(Purpose::Node).unwrap();
    let a = FileCipher::new(&k).unwrap();
    let b = FileCipher::new(&k).unwrap();
    let mut x = [0u8; 64];
    let mut y = [0u8; 64];
    a.apply(0, &mut x);
    b.apply(0, &mut y);
    assert_ne!(x, y);
    // The same header gives the same keystream.
    let a2 = FileCipher::with_header(&k, a.header()).unwrap();
    let mut z = [0u8; 64];
    a2.apply(0, &mut z);
    assert_eq!(x, z);
}

pub(crate) fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// Every file under `dir`, read raw.
pub(crate) fn files_holding(dir: &std::path::Path, needle: &[u8]) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if std::fs::read(&p).is_ok_and(|b| contains(&b, needle)) {
                out.push(p);
            }
        }
    }
    out
}

fn marker_engine(dir: &std::path::Path, choice: Choice, rows: i32) -> crate::Engine {
    let mut c = crate::EngineConfig::new(dir);
    // The store isn't sealed yet (SE2023): this test reads the log only.
    c.store = crate::StoreKind::Mem;
    c.checkpoint_interval = std::time::Duration::ZERO;
    c.log.sync = crate::log::SyncMode::Off;
    c.encryption = choice;
    let e = crate::Engine::open(c).unwrap();
    for id in 0..rows {
        let mut k = crate::keys::KeyPrefix {
            tenant: 42,
            shard: 0,
            object: 1,
            kind: crate::keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        crate::keys::memcmp::put_i32(&mut k, id);
        let mut t = e.begin(crate::txn::TxnOptions::default()).unwrap();
        t.put(
            k,
            bytes::Bytes::from(format!("ENCREST-MARKER-row-{id:06}-payload")),
        )
        .unwrap();
        t.commit()
            .unwrap()
            .log_ticket()
            .unwrap()
            .wait_applied()
            .unwrap();
    }
    e
}

/// The commit log's files hold no row in clear when the directory is
/// encrypted, and hold them when it isn't (so the test can see them).
#[test]
fn the_commit_log_holds_no_plaintext_of_known_rows() {
    let base = tmpdir("logmarker");
    for on in [false, true] {
        let dir = base.join(if on { "on" } else { "off" });
        let choice = if on { Choice::Env } else { Choice::Off };
        {
            let e = marker_engine(&dir, choice.clone(), 50);
            if !on || enabled_by_env() {
                assert_eq!(e.keyring().is_some(), on);
            }
            drop(e);
        }
        let found = files_holding(&dir, b"ENCREST-MARKER-row-");
        if on {
            assert!(found.is_empty(), "plaintext in {found:?}");
            assert_eq!(
                std::fs::read_to_string(dir.join(MARKER_NAME)).unwrap(),
                MARKER_ON
            );
        } else {
            assert!(!found.is_empty(), "the control saw no marker");
        }
        // Reopened: replay reads the sealed log back.
        let e = marker_engine(&dir, choice, 0);
        let mut k = crate::keys::KeyPrefix {
            tenant: 42,
            shard: 0,
            object: 1,
            kind: crate::keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        crate::keys::memcmp::put_i32(&mut k, 49);
        let mut t = e.begin(crate::txn::TxnOptions::default()).unwrap();
        let v = t
            .get(&k, crate::txn::ReadMode::Snapshot)
            .unwrap()
            .ready()
            .unwrap();
        assert_eq!(
            v.as_deref(),
            Some(&b"ENCREST-MARKER-row-000049-payload"[..])
        );
    }
    // An encrypted directory refuses to open with encryption off.
    let mut c = crate::EngineConfig::new(base.join("on"));
    c.store = crate::StoreKind::Mem;
    c.encryption = Choice::Off;
    let e = crate::Engine::open(c).unwrap_err().to_string();
    assert!(e.contains("is encrypted"), "{e}");
    let _ = std::fs::remove_dir_all(&base);
}

/// A directory with a log from before encryption stays plain and opens.
#[test]
fn a_directory_from_before_encryption_stays_plain() {
    let dir = tmpdir("legacy");
    drop(marker_engine(&dir, Choice::Off, 3));
    std::fs::remove_file(dir.join(MARKER_NAME)).unwrap();
    let e = marker_engine(&dir, Choice::Env, 3);
    assert!(e.keyring().is_none());
    assert_eq!(
        std::fs::read_to_string(dir.join(MARKER_NAME)).unwrap(),
        MARKER_PLAIN
    );
    drop(e);
    let _ = std::fs::remove_dir_all(&dir);
}

/// An encrypted data directory is registered with the seal seam (SE2073):
/// index files under `idx/u<unit>/` are sealed with the unit's tenant key,
/// page-aligned, and other paths with the node key; a plain directory and
/// paths outside stay plain; the registration ends with the keyring.
#[test]
fn index_files_under_an_encrypted_directory_are_sealed_through_the_seam() {
    use sprig_common::seal::files_for;
    let dir = tmpdir("seam");
    let k = Keyring::in_memory(kek(4)).unwrap();
    let got = open_dir(&dir, &Choice::With(k.clone())).unwrap().unwrap();
    assert!(Arc::ptr_eq(&got, &k));
    let ix = dir.join("idx").join("u77").join("t1");
    std::fs::create_dir_all(&ix).unwrap();
    let files = files_for(&ix.join("seg.idx"));
    assert!(files.sealed());
    let f = files.create(&ix.join("seg.idx")).unwrap();
    f.write_all_at(b"MARKER-seam-0123456789abcdef", 0).unwrap();
    f.sync_all().unwrap();
    drop(f);
    let raw = std::fs::read(ix.join("seg.idx")).unwrap();
    let h = Header::decode(&raw).unwrap().unwrap();
    assert_eq!(
        (h.purpose, h.base()),
        (Purpose::Tenant(77).code(), PAGE_LEN)
    );
    assert!(!contains(&raw, b"MARKER-seam"));
    let mut b = [0u8; 11];
    files_for(&ix.join("seg.idx"))
        .open(&ix.join("seg.idx"))
        .unwrap()
        .read_exact_at(&mut b, 0)
        .unwrap();
    assert_eq!(&b, b"MARKER-seam");
    let node = files_for(&dir.join("other").join("x"));
    let f = node.create(&dir.join("x")).unwrap();
    drop(f);
    let raw = std::fs::read(dir.join("x")).unwrap();
    assert_eq!(
        Header::decode(&raw).unwrap().unwrap().purpose,
        Purpose::Node.code()
    );
    assert!(!files_for(&std::env::temp_dir().join("elsewhere-xyz")).sealed());
    drop((got, k, files, node));
    assert!(
        !files_for(&ix.join("seg.idx")).sealed(),
        "ends with the keyring"
    );
    let plain = tmpdir("seam-plain");
    assert!(open_dir(&plain, &Choice::Off).unwrap().is_none());
    assert!(!files_for(&plain.join("idx/u1/x")).sealed());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&plain);
}

/// Temporary files are sealed with the process's own key (SE2028).
#[test]
fn a_temporary_file_is_sealed_with_the_process_key() {
    if temp_key().is_none() {
        return; // SPRIGDB_ENCRYPTION=off in this process
    }
    let d = tmpdir("temp");
    let p = d.join("spill");
    let f = std::fs::File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&p)
        .unwrap();
    let mut w = create_temp(f).unwrap().into_cursor(0);
    std::io::Write::write_all(&mut w, b"ENCREST-TEMP-MARKER-0123456789").unwrap();
    drop(w);
    assert!(files_holding(&d, b"ENCREST-TEMP-MARKER").is_empty());
    let mut back = Vec::new();
    std::io::Read::read_to_end(&mut open_temp(&p).unwrap().into_cursor(0), &mut back).unwrap();
    assert_eq!(back, b"ENCREST-TEMP-MARKER-0123456789");
    let _ = std::fs::remove_dir_all(&d);
}

/// RocksDB's files (SST, WAL, MANIFEST, its log) hold no row in clear when
/// the directory is encrypted, and hold them when it isn't (SE2023).
#[test]
fn the_store_holds_no_plaintext_of_known_rows() {
    let base = tmpdir("storemarker");
    for on in [false, true] {
        let dir = base.join(if on { "on" } else { "off" });
        {
            let mut c = crate::EngineConfig::new(&dir);
            c.store = crate::StoreKind::Rocks;
            c.checkpoint_interval = std::time::Duration::ZERO;
            c.log.sync = crate::log::SyncMode::Off;
            c.budget.engine_mb = 64;
            c.encryption = if on { Choice::Env } else { Choice::Off };
            let e = crate::Engine::open(c).unwrap();
            if on && e.keyring().is_none() {
                return; // SPRIGDB_ENCRYPTION=off in this process
            }
            for id in 0..200 {
                let mut k = crate::keys::KeyPrefix {
                    tenant: 42,
                    shard: 0,
                    object: 1,
                    kind: crate::keys::kind::PRIMARY,
                    index: 0,
                }
                .to_vec();
                crate::keys::memcmp::put_i32(&mut k, id);
                let mut t = e.begin(crate::txn::TxnOptions::default()).unwrap();
                t.put(k, bytes::Bytes::from(format!("ENCREST-STORE-row-{id:06}")))
                    .unwrap();
                t.commit()
                    .unwrap()
                    .log_ticket()
                    .unwrap()
                    .wait_applied()
                    .unwrap();
            }
            // Flushed to SST files.
            e.checkpoint().unwrap();
        }
        let found = files_holding(&dir.join("rocksdb"), b"ENCREST-STORE-row-");
        if on {
            assert!(found.is_empty(), "plaintext in {found:?}");
        } else {
            assert!(!found.is_empty(), "the control saw no marker");
        }
        // Reopened: the sealed store reads back.
        let mut c = crate::EngineConfig::new(&dir);
        c.store = crate::StoreKind::Rocks;
        c.checkpoint_interval = std::time::Duration::ZERO;
        c.encryption = if on { Choice::Env } else { Choice::Off };
        let e = crate::Engine::open(c).unwrap();
        let mut k = crate::keys::KeyPrefix {
            tenant: 42,
            shard: 0,
            object: 1,
            kind: crate::keys::kind::PRIMARY,
            index: 0,
        }
        .to_vec();
        crate::keys::memcmp::put_i32(&mut k, 199);
        let mut t = e.begin(crate::txn::TxnOptions::default()).unwrap();
        let v = t
            .get(&k, crate::txn::ReadMode::Snapshot)
            .unwrap()
            .ready()
            .unwrap();
        assert_eq!(v.as_deref(), Some(&b"ENCREST-STORE-row-000199"[..]));
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// SE2029: a node's start refuses its KEK inside the engine directory
/// unless it is a development or test node; a plaintext directory passes.
/// (Assumes `SPRIGDB_KEK`, `SPRIGDB_KEK_FILE` and `SPRIGDB_KEK_DEV` are unset in
/// the test process; the test cluster flag is passed in.)
#[test]
fn a_node_refuses_its_kek_inside_the_engine_directory() {
    if [provider::KEK_VAR, provider::KEK_FILE_VAR, KEK_DEV_VAR]
        .iter()
        .any(|v| std::env::var(v).is_ok())
    {
        return;
    }
    let dir = tmpdir("kekcheck");
    std::fs::write(dir.join(MARKER_NAME), MARKER_ON).unwrap();
    let e = check_node_kek(&dir, false).unwrap_err();
    assert_eq!(e.code(), Some(sprig_common::SprigCode::ConfigInvalid));
    assert!(e.message.contains("inside the engine directory"), "{e}");
    check_node_kek(&dir, true).unwrap();
    std::fs::write(dir.join(MARKER_NAME), MARKER_PLAIN).unwrap();
    check_node_kek(&dir, false).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// SE2220: the sweep counts the files each key seals (plaintext and
/// damaged headers apart, the keyring itself left out); an older key no
/// file names is forgotten, the newest key of a purpose never.
#[test]
fn the_sweep_counts_files_per_key_and_forgets_only_unused_older_keys() {
    let d = tmpdir("sweep");
    let r = Keyring::open(&d, kek(4)).unwrap();
    let seal = |name: &str, key: &Arc<DataKey>, n: usize| {
        let p = d.join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&p)
            .unwrap();
        let sf = SealedFile::init(f, Some(key)).unwrap();
        sf.write_all_at(&vec![7u8; n], 0).unwrap();
    };
    let old = r.writer_key(Purpose::Tenant(5)).unwrap();
    seal("streams/t5/a.seg", &old, 100);
    seal("idx/u5/b", &old, 50);
    let node = r.writer_key(Purpose::Node).unwrap();
    seal("raft/1.raftlog", &node, 10);
    std::fs::write(d.join("rocksdb-LOG"), b"plain text").unwrap();
    std::fs::write(d.join("cut"), b"SPRENC1\0short").unwrap();
    let new = r.rotate(Purpose::Tenant(5)).unwrap();
    let rep = sweep::sweep_dir(&d).unwrap();
    assert_eq!(rep.keys[&old.id()].files, 2);
    assert_eq!(rep.keys[&old.id()].bytes, 150 + 2 * HEADER_LEN);
    assert_eq!(rep.keys[&node.id()].files, 1);
    assert!(!rep.names(new));
    // The keyring file isn't counted; the plaintext file is.
    assert_eq!(rep.plain.files, 1, "{rep:?}");
    assert_eq!(rep.damaged, vec![d.join("cut")]);
    // The newest key of a purpose isn't forgotten, even with no file.
    assert!(r.forget_key(new).is_err());
    let (unused, _) = r.forget_unused(&d, true).unwrap();
    assert!(unused.is_empty(), "{unused:?}");
    // Once the old files are gone, the old key goes; the newest stays.
    std::fs::remove_dir_all(d.join("streams")).unwrap();
    std::fs::remove_dir_all(d.join("idx")).unwrap();
    let (unused, _) = r.forget_unused(&d, false).unwrap();
    assert_eq!(unused, vec![old.id()]);
    assert!(r.by_id(old.id()).is_ok(), "only listed");
    let (unused, _) = r.forget_unused(&d, true).unwrap();
    assert_eq!(unused, vec![old.id()]);
    assert!(r.by_id(old.id()).is_err());
    assert!(r.by_id(new).is_ok() && r.by_id(node.id()).is_ok());
    // Kept across a reopen.
    let r2 = Keyring::open(&d, kek(4)).unwrap();
    assert!(r2.by_id(old.id()).is_err());
    assert!(!r2.forget_key(old.id()).unwrap());
    let _ = std::fs::remove_dir_all(&d);
}
