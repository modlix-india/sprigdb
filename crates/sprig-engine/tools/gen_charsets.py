#!/usr/bin/env python3
"""Generates sprig-engine's character-set tables (data/charsets.bin.z) for koi8r, latin7, sjis, cp932 and eucjpms.

Every entry is an answer of a running server used as a black box (MySQL 8.4 and MariaDB 11.8; both are asked and
must agree, else the script stops). No server source file is read.

  decode  every code of the set (one byte, or the two/three bytes of a multi-byte character as a big-endian number)
          that is a character: HEX(CONVERT(CONVERT(UNHEX(code) USING cs) USING utf32)); a code answering '?' (other
          than 0x3F itself), NULL or more than one character is no character
  encode  every code point 0..0x10FFFF but the surrogates the set has a character for:
          HEX(CONVERT(CONVERT(UNHEX(cp as 8 hex digits) USING utf32) USING cs)) not '?' (0x3F alone)
  upper / lower
          per character of the set, HEX(UPPER(c)) / HEX(LOWER(c)) where it differs from the character
  byte weights
          koi8r_general_ci, latin7_general_ci, latin7_general_cs, latin7_estonian_cs:
          HEX(WEIGHT_STRING(CONVERT(UNHEX(byte) USING cs) COLLATE coll)), one byte each

Both servers need a table p.n (i INT PRIMARY KEY) holding 0..1114111.

Usage: gen_charsets.py --maria '<command running SQL from stdin, tab output, no header>' --mysql '<same>' --out F

Format after zlib inflation (little-endian):
  "SPC1", u16 charset_count, per charset:
    u8 name_len, name, u8 kind (1 single-byte, 2 multi-byte),
    u32 n, n x (u32 code, u32 cp)          decode
    u32 n, n x (u32 cp, u32 code)          encode, where it isn't the decode's inverse: the code points several
                                           codes decode to, and those no code decodes to; a code point the decode
                                           gives that the set can't encode is (cp, 0xFFFFFFFF)
    u32 n, n x (u32 code, u32 code)        upper (changed only)
    u32 n, n x (u32 code, u32 code)        lower (changed only)
  u16 table_count, per table: u8 name_len, name, 256 x u8 weight
"""
import argparse, shlex, struct, subprocess, sys, zlib

SETS = [("koi8r", 1), ("latin7", 1), ("sjis", 2), ("cp932", 2), ("eucjpms", 2)]
WEIGHTS = [("koi8r_general_ci", "koi8r"), ("latin7_general_ci", "latin7"), ("latin7_general_cs", "latin7"),
           ("latin7_estonian_cs", "latin7")]


def run(cmd, sql):
    p = subprocess.run(shlex.split(cmd), input=sql, capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(p.stderr)
    return [l.split("\t") for l in p.stdout.splitlines() if l]


def both(a, sql):
    m, y = run(a.maria, sql), run(a.mysql, sql)
    return m, y


def code_hex(code):
    if code < 0x100:
        return f"{code:02X}"
    if code < 0x10000:
        return f"{code:04X}"
    return f"{code:06X}"


def candidates(cs):
    """Every code that may be a character (one byte; two bytes with a high lead; eucjpms' 3-byte 8F codes)."""
    if cs in ("koi8r", "latin7"):
        return "SELECT i, LPAD(HEX(i),2,'0') AS h FROM p.n WHERE i < 256"
    q = ("SELECT i, IF(i < 256, LPAD(HEX(i),2,'0'), LPAD(HEX(i),4,'0')) AS h FROM p.n "
         "WHERE i < 256 OR (i BETWEEN 32768 AND 65535)")
    if cs == "eucjpms":
        q += " UNION ALL SELECT 9371648 + i, CONCAT('8F', LPAD(HEX(i),4,'0')) AS h FROM p.n WHERE i BETWEEN 41377 AND 65278"
    return q


def decode(a, cs):
    sql = (f"SELECT i, HEX(CONVERT(CONVERT(UNHEX(h) USING {cs}) USING utf32)) FROM ({candidates(cs)}) AS c "
           "ORDER BY i")
    m, y = both(a, sql)
    out = {}
    for rows in (m, y):
        d = {}
        for i, h in rows:
            i = int(i)
            if h in ("NULL", "") or len(h) != 8:
                continue
            cp = int(h, 16)
            if cp == 0x3F and i != 0x3F:
                continue
            d[i] = cp
        out[len(out)] = d
    if out[0] != out[1]:
        diff = sorted(set(out[0].items()) ^ set(out[1].items()))[:10]
        sys.exit(f"{cs}: decode differs between the servers: {diff}")
    return out[0]


def encode(a, cs):
    sql = (f"SELECT i, HEX(CONVERT(CONVERT(UNHEX(LPAD(HEX(i),8,'0')) USING utf32) USING {cs})) FROM p.n "
           "WHERE i NOT BETWEEN 55296 AND 57343 ORDER BY i")
    m, y = both(a, sql)
    res = []
    for rows in (m, y):
        e = {}
        for i, h in rows:
            i = int(i)
            if h in ("NULL", "") or (h == "3F" and i != 0x3F):
                continue
            e[i] = int(h, 16)
        res.append(e)
    if res[0] != res[1]:
        sys.exit(f"{cs}: encode differs between the servers")
    return res[0]


def cases(a, cs, dec):
    sql = (f"SELECT i, HEX(UPPER(CONVERT(UNHEX(h) USING {cs}))), HEX(LOWER(CONVERT(UNHEX(h) USING {cs}))) "
           f"FROM ({candidates(cs)}) AS c ORDER BY i")
    m, y = both(a, sql)
    res = []
    for rows in (m, y):
        up, lo = {}, {}
        for i, u, l in rows:
            i = int(i)
            if i not in dec:
                continue
            if int(u, 16) != i:
                up[i] = int(u, 16)
            if int(l, 16) != i:
                lo[i] = int(l, 16)
        res.append((up, lo))
    if res[0] != res[1]:
        sys.exit(f"{cs}: case maps differ between the servers")
    return res[0]


def weights(a, coll, cs):
    sql = (f"SELECT i, HEX(WEIGHT_STRING(CONVERT(UNHEX(LPAD(HEX(i),2,'0')) USING {cs}) COLLATE {coll})) "
           "FROM p.n WHERE i < 256 ORDER BY i")
    m, y = both(a, sql)
    if m != y:
        sys.exit(f"{coll}: weights differ between the servers")
    w = [int(h, 16) for _, h in m]
    if len(w) != 256 or any(x > 255 for x in w):
        sys.exit(f"{coll}: expected 256 one-byte weights")
    return w


def pairs(d):
    out = struct.pack("<I", len(d))
    for k in sorted(d):
        out += struct.pack("<II", k, d[k])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--maria", required=True)
    ap.add_argument("--mysql", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    blob = b"SPC1" + struct.pack("<H", len(SETS))
    for cs, kind in SETS:
        dec = decode(a, cs)
        enc = encode(a, cs)
        up, lo = cases(a, cs, dec)
        print(f"{cs}: {len(dec)} characters, {len(enc)} code points, upper {len(up)}, lower {len(lo)}",
              file=sys.stderr)
        blob += struct.pack("<B", len(cs)) + cs.encode() + struct.pack("<B", kind)
        inverse = {}
        for code in sorted(dec):
            inverse.setdefault(dec[code], []).append(code)
        over = {cp: code for cp, code in enc.items() if inverse.get(cp) != [code]}
        over.update({cp: 0xFFFFFFFF for cp in inverse if cp not in enc})
        print(f"{cs}: {len(over)} encode entries differ from the decode's inverse", file=sys.stderr)
        blob += pairs(dec) + pairs(over) + pairs(up) + pairs(lo)
    blob += struct.pack("<H", len(WEIGHTS))
    for coll, cs in WEIGHTS:
        w = weights(a, coll, cs)
        blob += struct.pack("<B", len(coll)) + coll.encode() + bytes(w)
    with open(a.out, "wb") as f:
        f.write(zlib.compress(blob, 9))
    print(f"wrote {a.out}: {len(blob)} bytes, {len(zlib.compress(blob, 9))} compressed", file=sys.stderr)


if __name__ == "__main__":
    main()
