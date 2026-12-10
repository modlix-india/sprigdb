//! Well-known text: reading it as each server does, and writing it.
//!
//! Observed on mysql:8.4 and mariadb:11.8:
//! - MySQL reads strictly: a line string needs two points, a ring four
//!   with the last equal to the first, a multipoint's points are all bare
//!   (`1 1, 2 2`) or all in parentheses (`(1 1), (2 2)`), nothing but
//!   spaces may follow, and `POINT EMPTY`, `GEOMCOLLECTION(...)`, a third
//!   coordinate and `nan`/`inf` are no geometry (3037).
//! - MariaDB ignores what follows the geometry, takes a line string of one
//!   point, reads only bare multipoint points, refuses a nested
//!   collection, and answers `NULL` for what it can't read.
//! - Both take `GEOMETRYCOLLECTION EMPTY` and `GEOMETRYCOLLECTION()`.
//! - Writing: MySQL puts each multipoint point in parentheses, MariaDB
//!   doesn't; MariaDB writes `-0` as `0`.

use super::model::{Geom, Line, Poly, Pt};

/// Reading rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rules {
    pub(crate) maria: bool,
}

struct P<'a> {
    s: &'a [u8],
    at: usize,
    r: Rules,
}

type R<T> = Result<T, ()>;

impl P<'_> {
    fn ws(&mut self) {
        while self.at < self.s.len() && self.s[self.at].is_ascii_whitespace() {
            self.at += 1;
        }
    }

    fn peek(&mut self) -> Option<u8> {
        self.ws();
        self.s.get(self.at).copied()
    }

    fn eat(&mut self, c: u8) -> bool {
        if self.peek() == Some(c) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, c: u8) -> R<()> {
        if self.eat(c) { Ok(()) } else { Err(()) }
    }

    fn word(&mut self) -> String {
        self.ws();
        let start = self.at;
        while self.at < self.s.len() && self.s[self.at].is_ascii_alphabetic() {
            self.at += 1;
        }
        String::from_utf8_lossy(&self.s[start..self.at]).to_ascii_uppercase()
    }

    fn number(&mut self) -> R<f64> {
        self.ws();
        let start = self.at;
        let s = self.s;
        let mut i = self.at;
        if i < s.len() && (s[i] == b'+' || s[i] == b'-') {
            i += 1;
        }
        let digits_from = i;
        while i < s.len() && s[i].is_ascii_digit() {
            i += 1;
        }
        let mut any = i > digits_from;
        if i < s.len() && s[i] == b'.' {
            i += 1;
            let f = i;
            while i < s.len() && s[i].is_ascii_digit() {
                i += 1;
            }
            any |= i > f;
        }
        if !any {
            return Err(());
        }
        if i < s.len() && (s[i] == b'e' || s[i] == b'E') {
            let mut j = i + 1;
            if j < s.len() && (s[j] == b'+' || s[j] == b'-') {
                j += 1;
            }
            let e = j;
            while j < s.len() && s[j].is_ascii_digit() {
                j += 1;
            }
            if j > e {
                i = j;
            }
        }
        self.at = i;
        let t = std::str::from_utf8(&s[start..i]).map_err(|_| ())?;
        let v: f64 = t.parse().map_err(|_| ())?;
        if !v.is_finite() {
            return Err(());
        }
        Ok(v)
    }

    fn pt(&mut self) -> R<Pt> {
        let x = self.number()?;
        let y = self.number()?;
        Ok(Pt::new(x, y))
    }

    /// `(x y, x y, ...)`
    fn points(&mut self) -> R<Line> {
        self.expect(b'(')?;
        let mut v = vec![self.pt()?];
        while self.eat(b',') {
            v.push(self.pt()?);
        }
        self.expect(b')')?;
        Ok(v)
    }

    fn line(&mut self) -> R<Line> {
        let l = self.points()?;
        if l.len() < 2 && !self.r.maria {
            return Err(());
        }
        Ok(l)
    }

    fn ring(&mut self) -> R<Line> {
        let l = self.points()?;
        if l.len() < 4 || l.first() != l.last() {
            return Err(());
        }
        Ok(l)
    }

    fn poly(&mut self) -> R<Poly> {
        self.expect(b'(')?;
        let mut v = vec![self.ring()?];
        while self.eat(b',') {
            v.push(self.ring()?);
        }
        self.expect(b')')?;
        Ok(v)
    }

    fn multipoint(&mut self) -> R<Vec<Pt>> {
        self.expect(b'(')?;
        let wrapped = self.peek() == Some(b'(');
        if wrapped && self.r.maria {
            return Err(());
        }
        let mut v = Vec::new();
        loop {
            if wrapped {
                self.expect(b'(')?;
                v.push(self.pt()?);
                self.expect(b')')?;
            } else {
                v.push(self.pt()?);
            }
            if !self.eat(b',') {
                break;
            }
        }
        self.expect(b')')?;
        Ok(v)
    }

    fn list<T>(&mut self, mut one: impl FnMut(&mut Self) -> R<T>) -> R<Vec<T>> {
        self.expect(b'(')?;
        let mut v = vec![one(self)?];
        while self.eat(b',') {
            v.push(one(self)?);
        }
        self.expect(b')')?;
        Ok(v)
    }

    fn geom(&mut self, depth: usize) -> R<Geom> {
        let w = self.word();
        Ok(match w.as_str() {
            "POINT" => {
                self.expect(b'(')?;
                let p = self.pt()?;
                self.expect(b')')?;
                Geom::Point(p)
            }
            "LINESTRING" => Geom::Line(self.line()?),
            "POLYGON" => Geom::Polygon(self.poly()?),
            "MULTIPOINT" => Geom::MultiPoint(self.multipoint()?),
            "MULTILINESTRING" => Geom::MultiLine(self.list(Self::line)?),
            "MULTIPOLYGON" => Geom::MultiPolygon(self.list(Self::poly)?),
            "GEOMETRYCOLLECTION" => {
                if self.peek() != Some(b'(') {
                    if self.word() == "EMPTY" {
                        return Ok(Geom::Collection(Vec::new()));
                    }
                    return Err(());
                }
                self.expect(b'(')?;
                if self.eat(b')') {
                    return Ok(Geom::Collection(Vec::new()));
                }
                let mut v = Vec::new();
                loop {
                    let save = self.at;
                    let inner = self.word();
                    self.at = save;
                    if inner == "GEOMETRYCOLLECTION" && (self.r.maria || depth == 0) {
                        return Err(());
                    }
                    v.push(self.geom(depth.saturating_sub(1))?);
                    if !self.eat(b',') {
                        break;
                    }
                }
                self.expect(b')')?;
                Geom::Collection(v)
            }
            _ => return Err(()),
        })
    }
}

/// How deep collections may nest in text.
const MAX_DEPTH: usize = 64;

/// Reads WKT as a server of `rules` does; `None` if it isn't a geometry.
pub(crate) fn parse(text: &[u8], rules: Rules) -> Option<Geom> {
    let mut p = P {
        s: text,
        at: 0,
        r: rules,
    };
    let g = p.geom(MAX_DEPTH).ok()?;
    if !rules.maria && p.peek().is_some() {
        return None;
    }
    Some(g)
}

/// A coordinate's text.
pub(crate) fn num(x: f64, maria: bool) -> String {
    if maria && x == 0.0 {
        return "0".to_owned();
    }
    crate::conv::fmt_double(x)
}

fn put_pt(out: &mut String, p: Pt, maria: bool) {
    out.push_str(&num(p.x, maria));
    out.push(' ');
    out.push_str(&num(p.y, maria));
}

fn put_points(out: &mut String, l: &[Pt], maria: bool) {
    out.push('(');
    for (i, p) in l.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        put_pt(out, *p, maria);
    }
    out.push(')');
}

fn put_poly(out: &mut String, p: &[Line], maria: bool) {
    out.push('(');
    for (i, r) in p.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        put_points(out, r, maria);
    }
    out.push(')');
}

/// Appends the WKT of `g` as a server writes it.
pub(crate) fn write(g: &Geom, maria: bool, out: &mut String) {
    out.push_str(g.ty().wkt_name());
    match g {
        Geom::Point(p) => {
            out.push('(');
            put_pt(out, *p, maria);
            out.push(')');
        }
        Geom::Line(l) => put_points(out, l, maria),
        Geom::Polygon(p) => put_poly(out, p, maria),
        Geom::MultiPoint(ps) => {
            out.push('(');
            for (i, p) in ps.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                if maria {
                    put_pt(out, *p, maria);
                } else {
                    out.push('(');
                    put_pt(out, *p, maria);
                    out.push(')');
                }
            }
            out.push(')');
        }
        Geom::MultiLine(ls) => {
            out.push('(');
            for (i, l) in ls.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                put_points(out, l, maria);
            }
            out.push(')');
        }
        Geom::MultiPolygon(ps) => {
            out.push('(');
            for (i, p) in ps.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                put_poly(out, p, maria);
            }
            out.push(')');
        }
        Geom::Collection(gs) => {
            if gs.is_empty() {
                out.push_str(" EMPTY");
                return;
            }
            out.push('(');
            for (i, g) in gs.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write(g, maria, out);
            }
            out.push(')');
        }
    }
}

/// The WKT of `g`.
pub(crate) fn text(g: &Geom, maria: bool) -> String {
    let mut s = String::new();
    write(g, maria, &mut s);
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    const MYSQL: Rules = Rules { maria: false };
    const MARIA: Rules = Rules { maria: true };

    fn round(s: &str, r: Rules) -> Option<String> {
        parse(s.as_bytes(), r).map(|g| text(&g, r.maria))
    }

    #[test]
    fn reads_as_each_server() {
        // The answers of mysql:8.4 and mariadb:11.8 (5 Dec 2026).
        assert_eq!(
            round(" POINT ( 1.5   -2e3 ) ", MYSQL).as_deref(),
            Some("POINT(1.5 -2000)")
        );
        assert_eq!(
            round("POINT(-0 123456789012345678)", MYSQL).as_deref(),
            Some("POINT(-0 1.2345678901234568e17)")
        );
        assert_eq!(
            round("POINT(-0 123456789012345678)", MARIA).as_deref(),
            Some("POINT(0 1.2345678901234568e17)")
        );
        assert_eq!(
            round("MULTIPOINT((1 1),(2 2))", MYSQL).as_deref(),
            Some("MULTIPOINT((1 1),(2 2))")
        );
        assert_eq!(round("MULTIPOINT((1 1),(2 2))", MARIA), None);
        assert_eq!(
            round("MULTIPOINT(1 1, 2 2)", MARIA).as_deref(),
            Some("MULTIPOINT(1 1,2 2)")
        );
        assert_eq!(round("MULTIPOINT(1 1, (2 2))", MYSQL), None);
        assert_eq!(round("POINT EMPTY", MYSQL), None);
        assert_eq!(round("LINESTRING(0 0)", MYSQL), None);
        assert_eq!(
            round("LINESTRING(0 0)", MARIA).as_deref(),
            Some("LINESTRING(0 0)")
        );
        assert_eq!(round("POLYGON((0 0,1 0,1 1))", MARIA), None);
        assert_eq!(round("POLYGON((0 0,1 0,1 1,0 1))", MYSQL), None);
        assert_eq!(round("POINT(1 2 3)", MARIA), None);
        assert_eq!(round("POINT(1 2) x", MYSQL), None);
        assert_eq!(round("POINT(1 2) x", MARIA).as_deref(), Some("POINT(1 2)"));
        assert_eq!(round("GEOMCOLLECTION(POINT(1 1))", MYSQL), None);
        assert_eq!(
            round("GEOMETRYCOLLECTION()", MARIA).as_deref(),
            Some("GEOMETRYCOLLECTION EMPTY")
        );
        assert_eq!(
            round(
                "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 1)),MULTIPOINT(1 1,2 2))",
                MYSQL
            )
            .as_deref(),
            Some("GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 1)),MULTIPOINT((1 1),(2 2)))")
        );
        assert_eq!(round("point(nan 1)", MARIA), None);
    }
}
