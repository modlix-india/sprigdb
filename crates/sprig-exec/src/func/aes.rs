//! `AES_ENCRYPT` and `AES_DECRYPT` (ER-920 to ER-925), as both servers
//! document them and answer them black-box:
//!
//! - the cipher is the session's `block_encryption_mode` (`aes-128-ecb`
//!   by default): MySQL 8.4 takes ECB, CBC, CFB1, CFB8, CFB128 and OFB at
//!   128, 192 and 256 bits; MariaDB 11.8 takes ECB, CBC and CTR, and also a
//!   mode as a fourth argument;
//! - the key is folded into the key length: byte `i` of the key is combined by
//!   exclusive or into byte `i % n` of `n` zero bytes. MySQL's fourth to sixth
//!   arguments instead derive it with HKDF or PBKDF2 over HMAC-SHA-512;
//! - ECB and CBC pad with PKCS#7 (a whole block for an exact multiple);
//!   the stream modes don't pad. A failed unpadding (a wrong key, a
//!   garbage input) is `NULL`;
//! - the IV (the first 16 bytes of the third argument) is used by every
//!   mode but ECB. MySQL fails with 1882 when it is shorter, and warns
//!   1618 when ECB is given one alone; MariaDB answers `NULL`, and says
//!   nothing.
//!
//! The AES block itself is the `aes` crate of `RustCrypto` (constant time; the
//! hardware instructions where the CPU has them). The modes, the padding,
//! the key folding and the key derivation are here.

use aes::cipher::{BlockCipherDecrypt, BlockCipherEncrypt, KeyInit};
use sprig_engine::keys::collation::Collation;
use sprig_engine::row::Value;

use super::hash;
use super::string::text;
use crate::error::{Result, SqlError};
use crate::expr::{Env, Node, string_node};
use crate::session::{Ctx, Persona};
use crate::types::{Derivation, ExprType, Kind, mb_max_len};

/// How the blocks of a message are chained.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Chain {
    /// Each block on its own; padded.
    Ecb,
    /// Each block combined (exclusive or) with the previous ciphertext block; padded.
    Cbc,
    /// Cipher feedback one bit at a time (MySQL).
    Cfb1,
    /// Cipher feedback one byte at a time (MySQL).
    Cfb8,
    /// Cipher feedback a block at a time (MySQL).
    Cfb128,
    /// Output feedback (MySQL).
    Ofb,
    /// A 128-bit big-endian counter from the IV (MariaDB).
    Ctr,
}

/// A `block_encryption_mode`: the key length and the chaining.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockMode {
    /// 128, 192 or 256.
    pub key_bits: u16,
    /// The chaining.
    pub chain: Chain,
}

/// MySQL 8.4's modes, in the order a number assigned to the variable
/// picks them (`SET block_encryption_mode = 1` is `aes-192-ecb`).
pub const MYSQL_MODES: [&str; 18] = [
    "aes-128-ecb",
    "aes-192-ecb",
    "aes-256-ecb",
    "aes-128-cbc",
    "aes-192-cbc",
    "aes-256-cbc",
    "aes-128-cfb1",
    "aes-192-cfb1",
    "aes-256-cfb1",
    "aes-128-cfb8",
    "aes-192-cfb8",
    "aes-256-cfb8",
    "aes-128-cfb128",
    "aes-192-cfb128",
    "aes-256-cfb128",
    "aes-128-ofb",
    "aes-192-ofb",
    "aes-256-ofb",
];

/// MariaDB 11.8's modes, in the same sense.
pub const MARIADB_MODES: [&str; 9] = [
    "aes-128-ecb",
    "aes-192-ecb",
    "aes-256-ecb",
    "aes-128-cbc",
    "aes-192-cbc",
    "aes-256-cbc",
    "aes-128-ctr",
    "aes-192-ctr",
    "aes-256-ctr",
];

impl Default for BlockMode {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl BlockMode {
    /// Both servers' default, `aes-128-ecb`.
    pub const DEFAULT: Self = Self {
        key_bits: 128,
        chain: Chain::Ecb,
    };

    /// A mode by its name, in any case (`aes-256-cbc`); `None` for a name
    /// neither server has.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        let l = name.to_ascii_lowercase();
        let rest = l.strip_prefix("aes-")?;
        let (bits, chain) = rest.split_once('-')?;
        let key_bits = match bits {
            "128" => 128,
            "192" => 192,
            "256" => 256,
            _ => return None,
        };
        let chain = match chain {
            "ecb" => Chain::Ecb,
            "cbc" => Chain::Cbc,
            "cfb1" => Chain::Cfb1,
            "cfb8" => Chain::Cfb8,
            "cfb128" => Chain::Cfb128,
            "ofb" => Chain::Ofb,
            "ctr" => Chain::Ctr,
            _ => return None,
        };
        Some(Self { key_bits, chain })
    }

    /// The mode's name, lower case, as both servers show it.
    #[must_use]
    pub fn name(self) -> String {
        let chain = match self.chain {
            Chain::Ecb => "ecb",
            Chain::Cbc => "cbc",
            Chain::Cfb1 => "cfb1",
            Chain::Cfb8 => "cfb8",
            Chain::Cfb128 => "cfb128",
            Chain::Ofb => "ofb",
            Chain::Ctr => "ctr",
        };
        format!("aes-{}-{chain}", self.key_bits)
    }

    /// Whether the persona's server takes this mode.
    #[must_use]
    pub fn allowed(self, persona: Persona) -> bool {
        match self.chain {
            Chain::Ecb | Chain::Cbc => true,
            Chain::Ctr => persona.is_maria(),
            Chain::Cfb1 | Chain::Cfb8 | Chain::Cfb128 | Chain::Ofb => !persona.is_maria(),
        }
    }

    /// The value `SET block_encryption_mode = v` keeps on the persona's
    /// server: the mode's name for a name it takes (any case), or for a
    /// number, the mode at that place in its list. `None`: the server's
    /// 1231.
    #[must_use]
    pub fn setting(v: &str, number: bool, persona: Persona) -> Option<&'static str> {
        let list: &[&'static str] = if persona.is_maria() {
            &MARIADB_MODES
        } else {
            &MYSQL_MODES
        };
        if number {
            return list.get(v.parse::<usize>().ok()?).copied();
        }
        list.iter().copied().find(|m| m.eq_ignore_ascii_case(v))
    }

    /// The key length in bytes.
    #[must_use]
    pub fn key_len(self) -> usize {
        usize::from(self.key_bits / 8)
    }

    /// Whether the mode reads an IV (all but ECB).
    #[must_use]
    pub fn needs_iv(self) -> bool {
        self.chain != Chain::Ecb
    }

    /// Whether the mode pads to whole blocks (ECB and CBC).
    #[must_use]
    pub fn padded(self) -> bool {
        matches!(self.chain, Chain::Ecb | Chain::Cbc)
    }
}

/// An expanded AES key.
enum Cipher {
    A128(aes::Aes128),
    A192(aes::Aes192),
    A256(aes::Aes256),
}

impl Cipher {
    /// The cipher of a 16-, 24- or 32-byte key.
    fn new(key: &[u8]) -> Self {
        match key.len() {
            16 => Self::A128(aes::Aes128::new_from_slice(key).unwrap_or_else(|_| unreachable!())),
            24 => Self::A192(aes::Aes192::new_from_slice(key).unwrap_or_else(|_| unreachable!())),
            _ => Self::A256(aes::Aes256::new_from_slice(key).unwrap_or_else(|_| unreachable!())),
        }
    }

    fn enc(&self, b: &mut [u8; 16]) {
        let mut blk = aes::Block::from(*b);
        match self {
            Self::A128(c) => c.encrypt_block(&mut blk),
            Self::A192(c) => c.encrypt_block(&mut blk),
            Self::A256(c) => c.encrypt_block(&mut blk),
        }
        *b = blk.into();
    }

    fn dec(&self, b: &mut [u8; 16]) {
        let mut blk = aes::Block::from(*b);
        match self {
            Self::A128(c) => c.decrypt_block(&mut blk),
            Self::A192(c) => c.decrypt_block(&mut blk),
            Self::A256(c) => c.decrypt_block(&mut blk),
        }
        *b = blk.into();
    }
}

/// The key folded into `n` bytes: byte `i` combined (exclusive or) into byte `i % n` of
/// zeros (both servers' rule for a key of any length).
#[must_use]
pub(crate) fn fold_key(key: &[u8], n: usize) -> Vec<u8> {
    let mut out = vec![0u8; n];
    for (i, b) in key.iter().enumerate() {
        out[i % n] ^= b;
    }
    out
}

fn block_at(data: &[u8], at: usize) -> [u8; 16] {
    let mut b = [0u8; 16];
    b.copy_from_slice(&data[at..at + 16]);
    b
}

fn xor_into(b: &mut [u8; 16], with: &[u8; 16]) {
    for (x, y) in b.iter_mut().zip(with) {
        *x ^= y;
    }
}

/// Encrypts `data` (any length) in `chain` with the IV `iv`.
fn encrypt(c: &Cipher, chain: Chain, iv: &[u8; 16], data: &[u8]) -> Vec<u8> {
    match chain {
        Chain::Ecb | Chain::Cbc => {
            let pad = 16 - data.len() % 16;
            let mut buf = Vec::with_capacity(data.len() + pad);
            buf.extend_from_slice(data);
            buf.resize(data.len() + pad, u8::try_from(pad).unwrap_or(16));
            let mut prev = *iv;
            for at in (0..buf.len()).step_by(16) {
                let mut b = block_at(&buf, at);
                if chain == Chain::Cbc {
                    xor_into(&mut b, &prev);
                }
                c.enc(&mut b);
                prev = b;
                buf[at..at + 16].copy_from_slice(&b);
            }
            buf
        }
        _ => stream(c, chain, iv, data, false),
    }
}

/// Decrypts `data` in `chain` with the IV `iv`; `None` when a padded
/// mode's input isn't whole blocks or its padding is wrong.
fn decrypt(c: &Cipher, chain: Chain, iv: &[u8; 16], data: &[u8]) -> Option<Vec<u8>> {
    match chain {
        Chain::Ecb | Chain::Cbc => {
            if data.is_empty() || data.len() % 16 != 0 {
                return None;
            }
            let mut out = Vec::with_capacity(data.len());
            let mut prev = *iv;
            for at in (0..data.len()).step_by(16) {
                let ct = block_at(data, at);
                let mut b = ct;
                c.dec(&mut b);
                if chain == Chain::Cbc {
                    xor_into(&mut b, &prev);
                }
                prev = ct;
                out.extend_from_slice(&b);
            }
            let pad = usize::from(*out.last()?);
            if pad == 0
                || pad > 16
                || out[out.len() - pad..]
                    .iter()
                    .any(|&x| usize::from(x) != pad)
            {
                return None;
            }
            out.truncate(out.len() - pad);
            Some(out)
        }
        _ => Some(stream(c, chain, iv, data, true)),
    }
}

/// The stream modes (no padding; the output is as long as the input).
fn stream(c: &Cipher, chain: Chain, iv: &[u8; 16], data: &[u8], decrypting: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut reg = *iv;
    match chain {
        Chain::Cfb128 => {
            for chunk in data.chunks(16) {
                let mut ks = reg;
                c.enc(&mut ks);
                for (i, &x) in chunk.iter().enumerate() {
                    let y = x ^ ks[i];
                    // The feedback is the ciphertext.
                    reg[i] = if decrypting { x } else { y };
                    out.push(y);
                }
            }
        }
        Chain::Cfb8 => {
            for &x in data {
                let mut ks = reg;
                c.enc(&mut ks);
                let y = x ^ ks[0];
                reg.copy_within(1.., 0);
                reg[15] = if decrypting { x } else { y };
                out.push(y);
            }
        }
        Chain::Cfb1 => {
            for &x in data {
                let mut y = 0u8;
                for bit in (0..8).rev() {
                    let mut ks = reg;
                    c.enc(&mut ks);
                    let inb = (x >> bit) & 1;
                    let outb = inb ^ (ks[0] >> 7);
                    y |= outb << bit;
                    let fb = if decrypting { inb } else { outb };
                    // Shift the register left one bit, the feedback bit in.
                    let mut carry = fb;
                    for r in reg.iter_mut().rev() {
                        let next = *r >> 7;
                        *r = (*r << 1) | carry;
                        carry = next;
                    }
                }
                out.push(y);
            }
        }
        Chain::Ofb => {
            for chunk in data.chunks(16) {
                c.enc(&mut reg);
                out.extend(chunk.iter().zip(reg.iter()).map(|(x, k)| x ^ k));
            }
        }
        Chain::Ctr => {
            let mut ctr = u128::from_be_bytes(reg);
            for chunk in data.chunks(16) {
                let mut ks = ctr.to_be_bytes();
                c.enc(&mut ks);
                out.extend(chunk.iter().zip(ks.iter()).map(|(x, k)| x ^ k));
                ctr = ctr.wrapping_add(1);
            }
        }
        Chain::Ecb | Chain::Cbc => unreachable!("padded modes go through blocks"),
    }
    out
}

/// HMAC-SHA-512 (RFC 2104 over FIPS 180-4).
fn hmac_sha512(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut k = if key.len() > 128 {
        hash::sha2(key, 512).unwrap_or_default()
    } else {
        key.to_vec()
    };
    k.resize(128, 0);
    let mut inner: Vec<u8> = k.iter().map(|b| b ^ 0x36).collect();
    inner.extend_from_slice(msg);
    let ih = hash::sha2(&inner, 512).unwrap_or_default();
    let mut outer: Vec<u8> = k.iter().map(|b| b ^ 0x5c).collect();
    outer.extend_from_slice(&ih);
    hash::sha2(&outer, 512).unwrap_or_default()
}

/// HKDF-SHA-512 (RFC 5869): `n` bytes from `ikm` with `salt` and `info`.
fn hkdf_sha512(ikm: &[u8], salt: &[u8], info: &[u8], n: usize) -> Vec<u8> {
    let prk = hmac_sha512(salt, ikm);
    let mut out = Vec::with_capacity(n + 64);
    let mut t: Vec<u8> = Vec::new();
    let mut i = 1u8;
    while out.len() < n {
        let mut m = t.clone();
        m.extend_from_slice(info);
        m.push(i);
        t = hmac_sha512(&prk, &m);
        out.extend_from_slice(&t);
        i = i.wrapping_add(1);
    }
    out.truncate(n);
    out
}

/// PBKDF2-HMAC-SHA-512 (RFC 8018): `n` bytes (at most one block).
fn pbkdf2_sha512(pw: &[u8], salt: &[u8], iterations: u32, n: usize) -> Vec<u8> {
    let mut m = salt.to_vec();
    m.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha512(pw, &m);
    let mut t = u.clone();
    for _ in 1..iterations {
        u = hmac_sha512(pw, &u);
        for (x, y) in t.iter_mut().zip(&u) {
            *x ^= y;
        }
    }
    t.truncate(n);
    t
}

/// MySQL's 3238: a KDF option that is `NULL` or too long.
fn kdf_size(limit: u32) -> SqlError {
    SqlError::new(
        3238,
        "HY000",
        format!(
            "KDF option size is invalid, please provide valid size < {limit} bytes and not NULL"
        ),
    )
}

/// MySQL's key from its KDF arguments (`kdf_name`, `salt`, `info` or
/// `iterations`), `n` bytes.
fn mysql_kdf(
    ctx: &mut Ctx<'_>,
    row: &[Value],
    key: &[u8],
    opts: &[Node],
    n: usize,
) -> Result<Vec<u8>> {
    let mut vals = Vec::with_capacity(opts.len());
    for o in opts {
        vals.push(text(o.eval(ctx, row)?));
    }
    // Each option: `NULL` or 256 bytes and longer is 3238.
    let opt = |i: usize, limit: usize| -> Result<Vec<u8>> {
        match vals.get(i) {
            None => Ok(Vec::new()),
            Some(None) => Err(kdf_size(u32::try_from(limit).unwrap_or(256))),
            Some(Some(b)) if b.len() >= limit => Err(kdf_size(u32::try_from(limit).unwrap_or(256))),
            Some(Some(b)) => Ok(b.to_vec()),
        }
    };
    let name = opt(0, 256)?;
    match name.as_slice() {
        b"hkdf" => {
            let salt = opt(1, 256)?;
            let info = opt(2, 256)?;
            Ok(hkdf_sha512(key, &salt, &info, n))
        }
        b"pbkdf2_hmac" => {
            let salt = opt(1, 256)?;
            // The count is read as text: five characters at most, then
            // its leading digits.
            let iterations = match vals.get(2) {
                None => 1000,
                Some(_) => {
                    let t = opt(2, 6)?;
                    leading_number(&t)
                }
            };
            if !(1000..=65535).contains(&iterations) {
                return Err(SqlError::new(
                    3236,
                    "HY000",
                    "For KDF method pbkdf2_hmac iterations value less than 1000 or more than 65535 is not allowed due to security reasons. Please provide iterations >= 1000 and iterations < 65535",
                ));
            }
            Ok(pbkdf2_sha512(
                key,
                &salt,
                u32::try_from(iterations).unwrap_or(1000),
                n,
            ))
        }
        _ => Err(SqlError::new(
            3235,
            "HY000",
            "KDF method name is not valid. Please use hkdf or pbkdf2_hmac method name",
        )),
    }
}

/// The number the leading digits of `t` spell (C's `atoi`: spaces, a
/// sign, digits); 0 without digits.
fn leading_number(t: &[u8]) -> i64 {
    let mut i = 0;
    while t.get(i).is_some_and(u8::is_ascii_whitespace) {
        i += 1;
    }
    let neg = t.get(i) == Some(&b'-');
    if matches!(t.get(i), Some(b'-' | b'+')) {
        i += 1;
    }
    let mut n: i64 = 0;
    while let Some(d) = t.get(i).filter(|c| c.is_ascii_digit()) {
        n = n.saturating_mul(10).saturating_add(i64::from(d - b'0'));
        i += 1;
    }
    if neg { -n } else { n }
}

/// The first 16 bytes of an IV; `None` when it is shorter.
fn iv16(iv: Option<&[u8]>) -> Option<[u8; 16]> {
    let b = iv?.get(..16)?;
    let mut out = [0u8; 16];
    out.copy_from_slice(b);
    Some(out)
}

/// Compiles `AES_ENCRYPT(str, key [, iv [, ...]])` or `AES_DECRYPT(...)`.
///
/// # Errors
///
/// 1582 for a wrong argument count, including (MySQL) two arguments when
/// the session's mode needs an IV.
pub(crate) fn build(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let decrypting = name == "AES_DECRYPT";
    let maria = env.maria();
    let max = if maria { 4 } else { 6 };
    if nodes.len() < 2 || nodes.len() > max {
        return Err(SqlError::param_count(name));
    }
    let mode = env.s.block_encryption_mode;
    let lower = name.to_ascii_lowercase();
    if !maria && nodes.len() == 2 && mode.needs_iv() {
        return Err(SqlError::param_count(&lower));
    }
    // The result's length: the argument's in bytes (MariaDB) or characters
    // (MySQL, decrypting), padded to whole blocks when encrypting in a
    // padded mode (MariaDB always counts the padding).
    // A number's text is ASCII: one byte a character. MySQL sizes a
    // decrypted number by its text (a double's is 22 characters, as
    // `string_node` gives it), an encrypted one by the number's own length.
    let a = &nodes[0];
    let mb = if a.ty.kind == Kind::Str {
        u64::from(mb_max_len(a.ty.coll))
    } else {
        1
    };
    let bytes = u64::from(a.ty.len) * mb;
    let args: Vec<Node> = nodes.into_iter().map(|n| string_node(n, env)).collect();
    let chars = u64::from(args[0].ty.len);
    let len = if decrypting {
        if maria { bytes } else { chars }
    } else if maria || mode.padded() {
        (bytes / 16 + 1) * 16
    } else {
        bytes
    };
    let len = u32::try_from(len).unwrap_or(u32::MAX);
    let ty = ExprType::string(len, Collation::Binary, Derivation::Coercible).nullable();
    Ok(Node::new(ty, lower.clone(), move |ctx, row| {
        let Some(s) = text(args[0].eval(ctx, row)?) else {
            return Ok(Value::Null);
        };
        let Some(k) = text(args[1].eval(ctx, row)?) else {
            return Ok(Value::Null);
        };
        let iv_val = match args.get(2) {
            Some(n) => Some(text(n.eval(ctx, row)?)),
            None => None,
        };
        let (mode, key) = if ctx.maria() {
            let mode = match args.get(3) {
                Some(n) => {
                    let Some(m) = text(n.eval(ctx, row)?) else {
                        return Ok(Value::Null);
                    };
                    match std::str::from_utf8(&m)
                        .ok()
                        .and_then(BlockMode::parse)
                        .filter(|m| m.allowed(Persona::MariaDb))
                    {
                        Some(m) => m,
                        None => return Ok(Value::Null),
                    }
                }
                None => mode,
            };
            (mode, fold_key(&k, mode.key_len()))
        } else {
            (mode, Vec::new())
        };
        let iv = if mode.needs_iv() {
            match iv16(iv_val.as_ref().and_then(|v| v.as_deref())) {
                Some(iv) => iv,
                None if ctx.maria() => return Ok(Value::Null),
                None => {
                    return Err(SqlError::new(
                        1882,
                        "HY000",
                        format!(
                            "The initialization vector supplied to {lower} is too short. Must be at least 16 bytes long"
                        ),
                    ));
                }
            }
        } else {
            // MySQL warns only for an IV alone: with key derivation
            // arguments after it, nothing is said.
            if iv_val.is_some() && args.len() == 3 && !ctx.maria() {
                ctx.warn(1618, "<IV> option ignored");
            }
            [0u8; 16]
        };
        let key = if ctx.maria() {
            key
        } else if args.len() > 3 {
            mysql_kdf(ctx, row, &k, &args[3..], mode.key_len())?
        } else {
            fold_key(&k, mode.key_len())
        };
        let c = Cipher::new(&key);
        Ok(if decrypting {
            match decrypt(&c, mode.chain, &iv, &s) {
                Some(p) => Value::Bytes(p.into()),
                None => Value::Null,
            }
        } else {
            Value::Bytes(encrypt(&c, mode.chain, &iv, &s).into())
        })
    }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        hash::hex_lower(b).to_ascii_uppercase()
    }

    fn enc(mode: &str, key: &[u8], iv: &[u8; 16], data: &[u8]) -> String {
        let m = BlockMode::parse(mode).unwrap();
        let c = Cipher::new(&fold_key(key, m.key_len()));
        let out = encrypt(&c, m.chain, iv, data);
        assert_eq!(decrypt(&c, m.chain, iv, &out).as_deref(), Some(data));
        hex(&out)
    }

    /// Answers of mysql:8.4.11 and mariadb:11.8.9 (black-box, 4 Dec 2026).
    #[test]
    fn modes_match_the_servers() {
        let iv = *b"1234567890123456";
        assert_eq!(
            enc("aes-128-ecb", b"key", &iv, b"text"),
            "15E36637363712FC2E699B9C95B75393"
        );
        assert_eq!(
            enc("aes-128-ecb", b"key", &iv, b""),
            "C717530F41F320757B4AA1BFAF11C42E"
        );
        assert_eq!(
            enc("aes-128-ecb", b"", &iv, b"text"),
            "300A9DCC07FCD6A22B98EE76B3B48D39"
        );
        assert_eq!(
            enc("aes-192-ecb", b"key", &iv, b"text"),
            "51177D6BE89376477481974A0AFE7707"
        );
        assert_eq!(
            enc("aes-256-ecb", b"key", &iv, b"text"),
            "7CFF494240A94E630202648B81B3C202"
        );
        assert_eq!(
            enc("aes-128-cbc", b"key", &iv, b"text"),
            "0B31099AA216CED99128F55ABDBF5D0E"
        );
        assert_eq!(
            enc("aes-192-cbc", b"key", &iv, b"text"),
            "7C054313B8DDBC6686EE75841CD17685"
        );
        assert_eq!(
            enc("aes-256-cbc", b"key", &iv, b"text"),
            "53C2A3389ACA49DC6D54A64FF0D653E4"
        );
        assert_eq!(enc("aes-128-cfb1", b"key", &iv, b"text"), "7F83BB84");
        assert_eq!(enc("aes-128-cfb8", b"key", &iv, b"text"), "06D5B87B");
        assert_eq!(enc("aes-128-cfb128", b"key", &iv, b"text"), "068817FE");
        assert_eq!(enc("aes-128-ofb", b"key", &iv, b"text"), "068817FE");
        assert_eq!(enc("aes-192-cfb8", b"key", &iv, b"text"), "0D0B3D84");
        assert_eq!(enc("aes-256-ofb", b"key", &iv, b"text"), "509A4888");
        assert_eq!(enc("aes-256-ctr", b"key", &iv, b"text"), "509A4888");
        let ff = [0xFFu8; 16];
        let z = [b'z'; 40];
        assert_eq!(
            enc("aes-256-ctr", b"key", &ff, &z),
            "CC819C867091107004C1983356E635ED9C664A2D6DBC905D862A3ED1589B1D4D36B1B61D2BBA9410"
        );
        assert_eq!(
            enc("aes-256-ofb", b"key", &ff, &z),
            "CC819C867091107004C1983356E635EDD2EA41F3028F7050A388E8F029D3B4C1E88299084E900538"
        );
        assert_eq!(
            enc("aes-256-cfb1", b"key", &ff, &z),
            "B927E9A35FB200B1496BAC2E61DB26F69659067A1C21ABFB21AA10300C030A6D841B880CD17EB31E"
        );
    }

    #[test]
    fn kdfs_match_mysql() {
        let c = |k: Vec<u8>| hex(&encrypt(&Cipher::new(&k), Chain::Ecb, &[0; 16], b"a"));
        assert_eq!(
            c(hkdf_sha512(b"k", b"", b"", 16)),
            "4AD35547E96792A09831B78BEDB8A04A"
        );
        assert_eq!(
            c(pbkdf2_sha512(b"k", b"", 1000, 16)),
            "10090AEFD35FD2D3C3ED81AC913132E7"
        );
        assert_eq!(
            c(pbkdf2_sha512(b"k", b"s", 65535, 16)),
            "7D0A2896CE99B96266E2FBCBF1482E0F"
        );
        assert_eq!(
            c(hkdf_sha512(b"k", b"salt", b"info", 32)),
            "553ABA2770FF25C978D796AE2C62C41E"
        );
        assert_eq!(
            c(pbkdf2_sha512(b"k", b"salt", 1234, 32)),
            "CFEDFA5E56144C584D11BFD817292F5B"
        );
    }

    #[test]
    fn bad_padding_and_lengths_are_none() {
        let c = Cipher::new(&fold_key(b"key", 16));
        let iv = [0u8; 16];
        assert!(decrypt(&c, Chain::Ecb, &iv, b"").is_none());
        assert!(decrypt(&c, Chain::Ecb, &iv, b"garbage").is_none());
        assert!(decrypt(&c, Chain::Ecb, &iv, &[b'x'; 16]).is_none());
        let other = Cipher::new(&fold_key(b"kez", 16));
        let ct = encrypt(&c, Chain::Ecb, &iv, b"text");
        assert!(decrypt(&other, Chain::Ecb, &iv, &ct).is_none());
        assert_eq!(decrypt(&c, Chain::Ofb, &iv, b"").as_deref(), Some(&b""[..]));
    }

    #[test]
    fn key_folding_wraps() {
        assert_eq!(fold_key(b"ab", 2), b"ab");
        assert_eq!(fold_key(&[1, 2, 3], 2), vec![1 ^ 3, 2]);
        assert_eq!(fold_key(b"", 3), vec![0, 0, 0]);
    }

    #[test]
    fn settings_per_persona() {
        assert_eq!(
            BlockMode::setting("AES-128-CBC", false, Persona::MySql),
            Some("aes-128-cbc")
        );
        assert_eq!(
            BlockMode::setting("aes-128-ctr", false, Persona::MySql),
            None
        );
        assert_eq!(
            BlockMode::setting("aes-128-ctr", false, Persona::MariaDb),
            Some("aes-128-ctr")
        );
        assert_eq!(
            BlockMode::setting("aes-128-ofb", false, Persona::MariaDb),
            None
        );
        assert_eq!(
            BlockMode::setting("1", true, Persona::MySql),
            Some("aes-192-ecb")
        );
        assert_eq!(
            BlockMode::setting("17", true, Persona::MySql),
            Some("aes-256-ofb")
        );
        assert_eq!(BlockMode::setting("18", true, Persona::MySql), None);
        assert_eq!(
            BlockMode::setting("8", true, Persona::MariaDb),
            Some("aes-256-ctr")
        );
        assert_eq!(BlockMode::setting("9", true, Persona::MariaDb), None);
        assert_eq!(
            BlockMode::setting(" aes-128-ecb", false, Persona::MySql),
            None
        );
        for m in MYSQL_MODES.iter().chain(&MARIADB_MODES) {
            assert_eq!(BlockMode::parse(m).unwrap().name(), *m);
        }
    }
}
