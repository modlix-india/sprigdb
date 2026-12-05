//! The tables of the character sets whose characters come from a table:
//! `koi8r` and `latin7` (one byte each) and `sjis`, `cp932` and `eucjpms`
//! (one to three bytes), from `data/charsets.bin.z`, built by
//! `tools/gen_charsets.py` from the answers of MySQL 8.4 and MariaDB 11.8
//! used as black boxes (the two agree on every entry): which codes are
//! characters and which character each is, which code each code point is
//! written as, the case of each character, and the weights of the
//! single-byte collations (`koi8r_general_ci`, `latin7_general_ci`,
//! `latin7_general_cs`, `latin7_estonian_cs`).
//!
//! A code is the character's bytes read as a big-endian number (`0x82A0`,
//! `0x8FA2AF`).

use std::collections::HashMap;
use std::io::Read;
use std::sync::OnceLock;

use super::Charset;

/// One table-driven character set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SetId {
    Koi8r = 0,
    Latin7 = 1,
    Sjis = 2,
    Cp932 = 3,
    Eucjpms = 4,
}

const SET_NAMES: [&str; 5] = ["koi8r", "latin7", "sjis", "cp932", "eucjpms"];

/// The single-byte collations' weight tables, in the file's order.
pub(super) const WEIGHT_NAMES: [&str; 4] = [
    "koi8r_general_ci",
    "latin7_general_ci",
    "latin7_general_cs",
    "latin7_estonian_cs",
];

/// One set's tables.
#[derive(Default)]
pub(super) struct Set {
    /// Code to character.
    pub(super) decode: HashMap<u32, char>,
    /// Character to code.
    pub(super) encode: HashMap<char, u32>,
    /// For a single-byte set: each byte's character (`None`: no character).
    pub(super) bytes: Vec<Option<char>>,
    /// Character to its upper and lower case, where they differ.
    pub(super) upper: HashMap<char, char>,
    pub(super) lower: HashMap<char, char>,
}

pub(super) struct Sets {
    sets: Vec<Set>,
    /// The single-byte collations' weights, in [`WEIGHT_NAMES`]' order.
    pub(super) weights: Vec<[u8; 256]>,
}

static DATA: &[u8] = include_bytes!("../../../data/charsets.bin.z");

pub(super) fn sets() -> &'static Sets {
    static T: OnceLock<Sets> = OnceLock::new();
    T.get_or_init(|| {
        // The data is compiled in; a failure here is a build defect, caught
        // by the unit tests.
        #[allow(clippy::expect_used)]
        parse(DATA).expect("sprig-engine's character-set tables are corrupt")
    })
}

/// The tables of `id`.
pub(super) fn set(id: SetId) -> &'static Set {
    &sets().sets[id as usize]
}

struct Reader<'a> {
    b: &'a [u8],
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        if self.b.len() < n {
            return None;
        }
        let (h, t) = self.b.split_at(n);
        self.b = t;
        Some(h)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_le_bytes([b[0], b[1]]))
    }
    fn u32(&mut self) -> Option<u32> {
        self.take(4)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn pairs(&mut self) -> Option<Vec<(u32, u32)>> {
        let n = self.u32()?;
        (0..n).map(|_| Some((self.u32()?, self.u32()?))).collect()
    }
    fn name(&mut self) -> Option<String> {
        let n = usize::from(self.u8()?);
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
}

fn parse(packed: &[u8]) -> Option<Sets> {
    let mut raw = Vec::new();
    flate2::read::ZlibDecoder::new(packed)
        .read_to_end(&mut raw)
        .ok()?;
    let mut r = Reader { b: &raw };
    if r.take(4)? != b"SPC1" {
        return None;
    }
    let mut by_name: HashMap<String, Set> = HashMap::new();
    for _ in 0..r.u16()? {
        let name = r.name()?;
        let kind = r.u8()?;
        let decode: HashMap<u32, char> = r
            .pairs()?
            .into_iter()
            .map(|(code, cp)| Some((code, char::from_u32(cp)?)))
            .collect::<Option<_>>()?;
        // The encoding is the decoding's inverse (the lowest code where
        // several decode to one character) but for the listed exceptions.
        let mut encode: HashMap<char, u32> = HashMap::new();
        let mut codes: Vec<(&u32, &char)> = decode.iter().collect();
        codes.sort_unstable();
        for (&code, &c) in codes {
            encode.entry(c).or_insert(code);
        }
        for (cp, code) in r.pairs()? {
            let c = char::from_u32(cp)?;
            if code == u32::MAX {
                encode.remove(&c);
            } else {
                encode.insert(c, code);
            }
        }
        let case = |pairs: Vec<(u32, u32)>| -> Option<HashMap<char, char>> {
            pairs
                .into_iter()
                .map(|(from, to)| Some((*decode.get(&from)?, *decode.get(&to)?)))
                .collect()
        };
        let upper = case(r.pairs()?)?;
        let lower = case(r.pairs()?)?;
        let bytes = if kind == 1 {
            (0u32..256).map(|b| decode.get(&b).copied()).collect()
        } else {
            Vec::new()
        };
        by_name.insert(
            name,
            Set {
                decode,
                encode,
                bytes,
                upper,
                lower,
            },
        );
    }
    let sets = SET_NAMES
        .iter()
        .map(|n| by_name.remove(*n))
        .collect::<Option<Vec<_>>>()?;
    let mut by_weight: HashMap<String, [u8; 256]> = HashMap::new();
    for _ in 0..r.u16()? {
        let name = r.name()?;
        let mut w = [0u8; 256];
        w.copy_from_slice(r.take(256)?);
        by_weight.insert(name, w);
    }
    let weights = WEIGHT_NAMES
        .iter()
        .map(|n| by_weight.remove(*n))
        .collect::<Option<Vec<_>>>()?;
    Some(Sets { sets, weights })
}

/// Windows-1252's characters at 0x80 to 0x9F, which both servers' `latin1`
/// is (five positions are unused there and stand for the control
/// character of that number).
const LATIN1_HIGH: [u32; 32] = [
    0x20AC, 0x81, 0x201A, 0x192, 0x201E, 0x2026, 0x2020, 0x2021, 0x2C6, 0x2030, 0x160, 0x2039,
    0x152, 0x8D, 0x17D, 0x8F, 0x90, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014, 0x2DC,
    0x2122, 0x161, 0x203A, 0x153, 0x9D, 0x17E, 0x178,
];

impl Charset {
    /// Every character set the engine has.
    pub const ALL: [Charset; 11] = [
        Charset::Binary,
        Charset::Ascii,
        Charset::Latin1,
        Charset::Utf8mb4,
        Charset::Utf16,
        Charset::Utf16le,
        Charset::Sjis,
        Charset::Cp932,
        Charset::Eucjpms,
        Charset::Koi8r,
        Charset::Latin7,
    ];

    /// The set's name, as the servers print it (`utf8mb4` for `utf8mb3`
    /// too: that is a column's flag).
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Charset::Binary => "binary",
            Charset::Ascii => "ascii",
            Charset::Latin1 => "latin1",
            Charset::Utf8mb4 => "utf8mb4",
            Charset::Utf16 => "utf16",
            Charset::Utf16le => "utf16le",
            Charset::Sjis => "sjis",
            Charset::Cp932 => "cp932",
            Charset::Eucjpms => "eucjpms",
            Charset::Koi8r => "koi8r",
            Charset::Latin7 => "latin7",
        }
    }

    /// The set named `name` (any case; `utf8mb3` and `utf8` are not here:
    /// they are `utf8mb4` with a flag the SQL layer keeps).
    #[must_use]
    pub fn by_name(name: &str) -> Option<Charset> {
        Self::ALL
            .into_iter()
            .find(|c| c.name().eq_ignore_ascii_case(name))
    }

    /// Whether a string of the set is held as UTF-8 (see [`Charset`]).
    #[must_use]
    pub fn holds_utf8(self) -> bool {
        matches!(
            self,
            Charset::Utf8mb4
                | Charset::Utf16
                | Charset::Utf16le
                | Charset::Sjis
                | Charset::Cp932
                | Charset::Eucjpms
        )
    }

    /// Whether the set is a Unicode one (every character): what the
    /// servers' character-set aggregation prefers.
    #[must_use]
    pub fn unicode(self) -> bool {
        matches!(self, Charset::Utf8mb4 | Charset::Utf16 | Charset::Utf16le)
    }

    /// The most bytes one character takes in the set's own encoding.
    #[must_use]
    pub fn mbmaxlen(self) -> u32 {
        match self {
            Charset::Utf8mb4 | Charset::Utf16 | Charset::Utf16le => 4,
            Charset::Eucjpms => 3,
            Charset::Sjis | Charset::Cp932 => 2,
            _ => 1,
        }
    }

    /// The fewest bytes one character takes (2 for `utf16`: a client
    /// can't use such a set).
    #[must_use]
    pub fn mbminlen(self) -> u32 {
        match self {
            Charset::Utf16 | Charset::Utf16le => 2,
            _ => 1,
        }
    }

    fn table(self) -> Option<&'static Set> {
        Some(set(match self {
            Charset::Koi8r => SetId::Koi8r,
            Charset::Latin7 => SetId::Latin7,
            Charset::Sjis => SetId::Sjis,
            Charset::Cp932 => SetId::Cp932,
            Charset::Eucjpms => SetId::Eucjpms,
            _ => return None,
        }))
    }

    /// The character a byte of a single-byte set stands for (`binary`: the
    /// byte's own number, as a binary string read as text would be
    /// checked elsewhere).
    #[must_use]
    pub fn byte_char(self, b: u8) -> Option<char> {
        match self {
            Charset::Latin1 => {
                let cp = match b {
                    0x80..=0x9F => LATIN1_HIGH[usize::from(b - 0x80)],
                    _ => u32::from(b),
                };
                char::from_u32(cp)
            }
            Charset::Koi8r | Charset::Latin7 => self
                .table()
                .and_then(|t| t.bytes.get(usize::from(b)).copied().flatten()),
            _ => b.is_ascii().then_some(char::from(b)),
        }
    }

    /// The byte of a single-byte set that stands for `c`, if it has one.
    #[must_use]
    pub fn char_byte(self, c: char) -> Option<u8> {
        let cp = u32::from(c);
        match self {
            Charset::Ascii => u8::try_from(cp).ok().filter(u8::is_ascii),
            Charset::Latin1 => {
                if cp < 0x80 || (0xA0..=0xFF).contains(&cp) {
                    return u8::try_from(cp).ok();
                }
                LATIN1_HIGH
                    .iter()
                    .position(|h| *h == cp)
                    .and_then(|i| u8::try_from(0x80 + i).ok())
            }
            Charset::Koi8r | Charset::Latin7 => self
                .table()
                .and_then(|t| t.encode.get(&c))
                .and_then(|&code| u8::try_from(code).ok()),
            _ => None,
        }
    }

    /// Whether the set has character `c`.
    #[must_use]
    pub fn has_char(self, c: char) -> bool {
        match self {
            Charset::Binary | Charset::Utf8mb4 | Charset::Utf16 | Charset::Utf16le => true,
            Charset::Sjis | Charset::Cp932 | Charset::Eucjpms => self.code(c).is_some(),
            _ => self.char_byte(c).is_some(),
        }
    }

    /// The code of `c` in a table-driven set (its bytes as a big-endian
    /// number); a single-byte set's byte.
    #[must_use]
    pub fn code(self, c: char) -> Option<u32> {
        match self {
            Charset::Sjis | Charset::Cp932 | Charset::Eucjpms => {
                if c.is_ascii() {
                    return Some(u32::from(c));
                }
                self.table().and_then(|t| t.encode.get(&c).copied())
            }
            _ => self.char_byte(c).map(u32::from),
        }
    }

    /// The upper case of `c` in a table-driven set, where the servers
    /// change it (`None`: unchanged).
    #[must_use]
    pub fn upper(self, c: char) -> Option<char> {
        self.table().and_then(|t| t.upper.get(&c).copied())
    }

    /// The lower case of `c` in a table-driven set (`None`: unchanged).
    #[must_use]
    pub fn lower(self, c: char) -> Option<char> {
        self.table().and_then(|t| t.lower.get(&c).copied())
    }

    /// Appends `c` in the set's own encoding; `false` (nothing appended)
    /// if the set lacks it.
    pub fn put_char(self, c: char, out: &mut Vec<u8>) -> bool {
        let mut buf = [0u16; 2];
        match self {
            Charset::Binary | Charset::Utf8mb4 => {
                let mut b = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut b).as_bytes());
            }
            Charset::Utf16 => {
                for u in c.encode_utf16(&mut buf) {
                    out.extend_from_slice(&u.to_be_bytes());
                }
            }
            Charset::Utf16le => {
                for u in c.encode_utf16(&mut buf) {
                    out.extend_from_slice(&u.to_le_bytes());
                }
            }
            Charset::Sjis | Charset::Cp932 | Charset::Eucjpms => {
                let Some(code) = self.code(c) else {
                    return false;
                };
                let b = code.to_be_bytes();
                let skip = b.iter().take(3).take_while(|&&x| x == 0).count();
                out.extend_from_slice(&b[skip..]);
            }
            _ => match self.char_byte(c) {
                Some(b) => out.push(b),
                None => return false,
            },
        }
        true
    }

    /// `held` (a string of the set as the engine holds it) in the set's
    /// own encoding. A character the set lacks (only after a defect)
    /// becomes `?`.
    #[must_use]
    pub fn octets(self, held: &[u8]) -> std::borrow::Cow<'_, [u8]> {
        use std::borrow::Cow;
        if !self.holds_utf8() || self == Charset::Utf8mb4 {
            return Cow::Borrowed(held);
        }
        if held.is_ascii() && !matches!(self, Charset::Utf16 | Charset::Utf16le) {
            return Cow::Borrowed(held);
        }
        let mut out = Vec::with_capacity(held.len() * 2);
        for c in String::from_utf8_lossy(held).chars() {
            if !self.put_char(c, &mut out) {
                out.push(b'?');
            }
        }
        Cow::Owned(out)
    }

    /// How many bytes `held` takes in the set's own encoding (`LENGTH`).
    #[must_use]
    pub fn octet_len(self, held: &[u8]) -> usize {
        match self {
            Charset::Utf16 | Charset::Utf16le => String::from_utf8_lossy(held)
                .chars()
                .map(|c| c.len_utf16() * 2)
                .sum(),
            Charset::Sjis | Charset::Cp932 | Charset::Eucjpms if !held.is_ascii() => {
                self.octets(held).len()
            }
            _ => held.len(),
        }
    }

    /// The longest prefix of `held` (its length in held bytes, at a
    /// character boundary) whose own encoding takes at most `max` bytes.
    #[must_use]
    pub fn octet_prefix(self, held: &[u8], max: usize) -> usize {
        if !self.holds_utf8() || self == Charset::Utf8mb4 {
            let mut keep = max.min(held.len());
            if self == Charset::Utf8mb4 {
                while keep > 0 && keep < held.len() && held[keep] & 0xC0 == 0x80 {
                    keep -= 1;
                }
            }
            return keep;
        }
        let text = String::from_utf8_lossy(held);
        let mut own = 0;
        let mut buf = Vec::with_capacity(4);
        for (i, c) in text.char_indices() {
            buf.clear();
            if !self.put_char(c, &mut buf) {
                buf.push(b'?');
            }
            if own + buf.len() > max {
                return i;
            }
            own += buf.len();
        }
        held.len()
    }

    /// Reads `b`, bytes in the set's own encoding, into the form the
    /// engine holds. Bytes that are no character of the set (an incomplete
    /// or unassigned sequence, a lone surrogate) become `?`; the offset of
    /// the first such byte is returned too.
    #[must_use]
    pub fn from_octets(self, b: &[u8]) -> (Vec<u8>, Option<usize>) {
        let mut bad: Option<usize> = None;
        match self {
            Charset::Utf16 | Charset::Utf16le => {
                let le = self == Charset::Utf16le;
                let units: Vec<u16> = b
                    .chunks(2)
                    .filter(|pair| pair.len() == 2)
                    .map(|pair| {
                        if le {
                            u16::from_le_bytes([pair[0], pair[1]])
                        } else {
                            u16::from_be_bytes([pair[0], pair[1]])
                        }
                    })
                    .collect();
                let mut out = String::with_capacity(units.len());
                let mut i = 0;
                for unit in char::decode_utf16(units.iter().copied()) {
                    if let Ok(ch) = unit {
                        out.push(ch);
                        i += ch.len_utf16() * 2;
                    } else {
                        // One `?` a byte, as MariaDB reads it (MySQL's
                        // `CONVERT` gives NULL).
                        bad.get_or_insert(i);
                        out.push_str("??");
                        i += 2;
                    }
                }
                if b.len() % 2 == 1 {
                    bad.get_or_insert(b.len() - 1);
                    out.push('?');
                }
                (out.into_bytes(), bad)
            }
            Charset::Sjis | Charset::Cp932 | Charset::Eucjpms => {
                let Some(t) = self.table() else {
                    return (b.to_vec(), None);
                };
                let mut out = String::with_capacity(b.len() * 2);
                let mut i = 0;
                while i < b.len() {
                    let lead = b[i];
                    if lead < 0x80 {
                        out.push(char::from(lead));
                        i += 1;
                        continue;
                    }
                    let len = self.lead_len(lead);
                    let code = (len > 1 && i + len <= b.len())
                        .then(|| {
                            b[i..i + len]
                                .iter()
                                .fold(0u32, |acc, &byte| (acc << 8) | u32::from(byte))
                        })
                        .or_else(|| (len == 1).then_some(u32::from(lead)));
                    if let Some(&ch) = code.and_then(|k| t.decode.get(&k)) {
                        out.push(ch);
                        i += len;
                    } else {
                        bad.get_or_insert(i);
                        out.push('?');
                        i += 1;
                    }
                }
                (out.into_bytes(), bad)
            }
            Charset::Utf8mb4 => {
                if std::str::from_utf8(b).is_ok() {
                    return (b.to_vec(), None);
                }
                let mut out = String::with_capacity(b.len());
                let mut at = 0;
                loop {
                    let Err(e) = std::str::from_utf8(&b[at..]) else {
                        out.push_str(std::str::from_utf8(&b[at..]).unwrap_or(""));
                        break;
                    };
                    let good = e.valid_up_to();
                    out.push_str(std::str::from_utf8(&b[at..at + good]).unwrap_or(""));
                    let skip = e.error_len().unwrap_or(b.len() - at - good).max(1);
                    bad.get_or_insert(at + good);
                    out.push('?');
                    at += good + skip;
                }
                (out.into_bytes(), bad)
            }
            _ => (b.to_vec(), None),
        }
    }

    /// How many bytes a character of a Japanese set takes, by its first
    /// byte (1 where the byte is no lead byte).
    fn lead_len(self, x: u8) -> usize {
        match self {
            Charset::Sjis | Charset::Cp932 => match x {
                0x81..=0x9F | 0xE0..=0xFC => 2,
                _ => 1,
            },
            Charset::Eucjpms => match x {
                0x8F => 3,
                0x8E | 0xA1..=0xFE => 2,
                _ => 1,
            },
            _ => 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_load() {
        let s = sets();
        assert_eq!(s.weights.len(), 4);
        let koi = set(SetId::Koi8r);
        assert_eq!(koi.bytes.len(), 256);
        // KOI8-R 0xC1 is а, 0xE1 is А.
        assert_eq!(koi.bytes[0xC1], Some('а'));
        assert_eq!(koi.upper.get(&'а'), Some(&'А'));
        let sjis = set(SetId::Sjis);
        assert_eq!(sjis.decode.get(&0x82A0), Some(&'あ'));
        assert_eq!(sjis.encode.get(&'あ'), Some(&0x82A0));
        assert_eq!(sjis.decode.get(&0xB1), Some(&'ｱ'));
        // cp932's NEC and IBM duplicates encode to one code each.
        let cp = set(SetId::Cp932);
        assert!(cp.decode.len() > cp.encode.len());
        let euc = set(SetId::Eucjpms);
        assert_eq!(euc.decode.get(&0xA4A2), Some(&'あ'));
        assert!(euc.decode.keys().any(|&c| c > 0xFF_FFFF / 2));
    }

    #[test]
    fn own_bytes_round_trip() {
        for (cs, text, hex) in [
            (Charset::Utf16, "aあ😀", "00613042D83DDE00"),
            (Charset::Utf16le, "aあ", "61004230"),
            (Charset::Sjis, "aあｱ", "6182A0B1"),
            (Charset::Cp932, "aあ", "6182A0"),
            (Charset::Eucjpms, "aあ", "61A4A2"),
            (Charset::Koi8r, "aа", "61C1"),
        ] {
            let held: Vec<u8> = if cs.holds_utf8() {
                text.as_bytes().to_vec()
            } else {
                text.chars()
                    .map(|c| cs.char_byte(c).unwrap_or(b'?'))
                    .collect()
            };
            let own = cs.octets(&held);
            let h: String = own.iter().fold(String::new(), |mut out, b| {
                use std::fmt::Write as _;
                let _ = write!(out, "{b:02X}");
                out
            });
            assert_eq!(h, hex, "{cs:?}");
            assert_eq!(cs.octet_len(&held), own.len(), "{cs:?}");
            let (back, bad) = cs.from_octets(&own);
            assert_eq!(back, held, "{cs:?}");
            assert!(bad.is_none());
        }
        let (held, bad) = Charset::Sjis.from_octets(&[0x61, 0x82]);
        assert_eq!(held, b"a?");
        assert_eq!(bad, Some(1));
        let (held, bad) = Charset::Utf16.from_octets(&[0xD8, 0x3D, 0x00, 0x61]);
        assert_eq!(held, b"??a");
        assert!(bad.is_some());
        assert!(!Charset::Sjis.has_char('中') || Charset::Sjis.code('中').is_some());
        assert!(!Charset::Koi8r.has_char('é'));
    }
}
