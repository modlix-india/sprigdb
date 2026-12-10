//! Geometry values: the model the spatial functions work on, and the two
//! byte forms both servers use.
//!
//! - **WKB** (OGC well-known binary): a byte-order byte (`0` big-endian,
//!   `1` little-endian), a `u32` type (1 point to 7 collection), then the
//!   coordinates as doubles. `ST_AsBinary` writes it little-endian.
//! - **The stored form** (what a geometry column and every geometry
//!   expression hold, and what `SELECT g` sends): the SRID as a
//!   little-endian `u32`, then the WKB, little-endian.

/// One coordinate pair.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Pt {
    pub(crate) x: f64,
    pub(crate) y: f64,
}

impl Pt {
    pub(crate) fn new(x: f64, y: f64) -> Self {
        Self { x, y }
    }
}

/// A linear ring or line string: its points.
pub(crate) type Line = Vec<Pt>;
/// A polygon: its exterior ring, then its holes.
pub(crate) type Poly = Vec<Line>;

/// One geometry.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Geom {
    Point(Pt),
    Line(Line),
    Polygon(Poly),
    MultiPoint(Vec<Pt>),
    MultiLine(Vec<Line>),
    MultiPolygon(Vec<Poly>),
    Collection(Vec<Geom>),
}

/// The seven geometry types, by their WKB number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GeoType {
    /// Any geometry (a `GEOMETRY` column; WKB type 0 never occurs).
    Geometry = 0,
    /// `POINT`.
    Point = 1,
    /// `LINESTRING`.
    LineString = 2,
    /// `POLYGON`.
    Polygon = 3,
    /// `MULTIPOINT`.
    MultiPoint = 4,
    /// `MULTILINESTRING`.
    MultiLineString = 5,
    /// `MULTIPOLYGON`.
    MultiPolygon = 6,
    /// `GEOMETRYCOLLECTION` (`GEOMCOLLECTION` on MySQL).
    Collection = 7,
}

impl GeoType {
    /// The type of a column type's name (`geometry`, `point`, ...,
    /// `geomcollection` on MySQL).
    #[must_use]
    pub fn of_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "geometry" => Self::Geometry,
            "point" => Self::Point,
            "linestring" => Self::LineString,
            "polygon" => Self::Polygon,
            "multipoint" => Self::MultiPoint,
            "multilinestring" => Self::MultiLineString,
            "multipolygon" => Self::MultiPolygon,
            "geometrycollection" | "geomcollection" => Self::Collection,
            _ => return None,
        })
    }

    /// The column type's name as the server prints it (`geomcollection`
    /// on MySQL, `geometrycollection` on MariaDB).
    #[must_use]
    pub fn column_name(self, maria: bool) -> &'static str {
        match self {
            Self::Geometry => "geometry",
            Self::Point => "point",
            Self::LineString => "linestring",
            Self::Polygon => "polygon",
            Self::MultiPoint => "multipoint",
            Self::MultiLineString => "multilinestring",
            Self::MultiPolygon => "multipolygon",
            Self::Collection if maria => "geometrycollection",
            Self::Collection => "geomcollection",
        }
    }

    /// The WKT keyword (`ST_GeometryType`'s answer on MariaDB).
    #[must_use]
    pub fn wkt_name(self) -> &'static str {
        match self {
            Self::Geometry => "GEOMETRY",
            Self::Point => "POINT",
            Self::LineString => "LINESTRING",
            Self::Polygon => "POLYGON",
            Self::MultiPoint => "MULTIPOINT",
            Self::MultiLineString => "MULTILINESTRING",
            Self::MultiPolygon => "MULTIPOLYGON",
            Self::Collection => "GEOMETRYCOLLECTION",
        }
    }

    /// `ST_GeometryType`'s answer, and the name in messages.
    #[must_use]
    pub fn type_name(self, maria: bool) -> &'static str {
        match self {
            Self::Collection if !maria => "GEOMCOLLECTION",
            t => t.wkt_name(),
        }
    }

    fn of_code(code: u32) -> Option<Self> {
        Some(match code {
            1 => Self::Point,
            2 => Self::LineString,
            3 => Self::Polygon,
            4 => Self::MultiPoint,
            5 => Self::MultiLineString,
            6 => Self::MultiPolygon,
            7 => Self::Collection,
            _ => return None,
        })
    }

    /// Whether a value of type `t` may be stored in a column of this type.
    #[must_use]
    pub fn holds(self, t: GeoType) -> bool {
        self == Self::Geometry || self == t
    }
}

impl Geom {
    pub(crate) fn ty(&self) -> GeoType {
        match self {
            Geom::Point(_) => GeoType::Point,
            Geom::Line(_) => GeoType::LineString,
            Geom::Polygon(_) => GeoType::Polygon,
            Geom::MultiPoint(_) => GeoType::MultiPoint,
            Geom::MultiLine(_) => GeoType::MultiLineString,
            Geom::MultiPolygon(_) => GeoType::MultiPolygon,
            Geom::Collection(_) => GeoType::Collection,
        }
    }

    /// Whether the geometry has no points (an empty collection, or one of
    /// empty collections).
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Geom::Collection(gs) => gs.iter().all(Geom::is_empty),
            _ => false,
        }
    }

    /// Every point, in order.
    pub(crate) fn for_each_point(&self, f: &mut impl FnMut(Pt)) {
        match self {
            Geom::Point(p) => f(*p),
            Geom::Line(l) | Geom::MultiPoint(l) => l.iter().copied().for_each(f),
            Geom::Polygon(rs) | Geom::MultiLine(rs) => {
                rs.iter().flatten().copied().for_each(f);
            }
            Geom::MultiPolygon(ps) => ps.iter().flatten().flatten().copied().for_each(f),
            Geom::Collection(gs) => gs.iter().for_each(|g| g.for_each_point(f)),
        }
    }

    /// The bounding box: `(min x, min y, max x, max y)`; `None` when empty.
    pub(crate) fn bbox(&self) -> Option<(f64, f64, f64, f64)> {
        let mut b: Option<(f64, f64, f64, f64)> = None;
        self.for_each_point(&mut |p| {
            b = Some(match b {
                None => (p.x, p.y, p.x, p.y),
                Some((a, c, d, e)) => (a.min(p.x), c.min(p.y), d.max(p.x), e.max(p.y)),
            });
        });
        b
    }

    /// Applies `f` to every point.
    pub(crate) fn map_points(&mut self, f: &impl Fn(Pt) -> Pt) {
        let line = |l: &mut Line| l.iter_mut().for_each(|p| *p = f(*p));
        match self {
            Geom::Point(p) => *p = f(*p),
            Geom::Line(l) | Geom::MultiPoint(l) => line(l),
            Geom::Polygon(rs) | Geom::MultiLine(rs) => rs.iter_mut().for_each(line),
            Geom::MultiPolygon(ps) => ps.iter_mut().flatten().for_each(line),
            Geom::Collection(gs) => gs.iter_mut().for_each(|g| g.map_points(f)),
        }
    }

    /// Whether every coordinate is a finite number.
    pub(crate) fn finite(&self) -> bool {
        let mut ok = true;
        self.for_each_point(&mut |p| ok &= p.x.is_finite() && p.y.is_finite());
        ok
    }
}

/// A geometry and its SRID: one stored value.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Value {
    pub(crate) srid: u32,
    pub(crate) geom: Geom,
}

/// What reading WKB met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WkbError {
    /// The bytes are no geometry.
    Invalid,
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], WkbError> {
        let end = self.at.checked_add(n).ok_or(WkbError::Invalid)?;
        let s = self.b.get(self.at..end).ok_or(WkbError::Invalid)?;
        self.at = end;
        Ok(s)
    }

    fn u32(&mut self, le: bool) -> Result<u32, WkbError> {
        let s: [u8; 4] = self.take(4)?.try_into().map_err(|_| WkbError::Invalid)?;
        Ok(if le {
            u32::from_le_bytes(s)
        } else {
            u32::from_be_bytes(s)
        })
    }

    fn f64(&mut self, le: bool) -> Result<f64, WkbError> {
        let s: [u8; 8] = self.take(8)?.try_into().map_err(|_| WkbError::Invalid)?;
        Ok(if le {
            f64::from_le_bytes(s)
        } else {
            f64::from_be_bytes(s)
        })
    }

    fn pt(&mut self, le: bool) -> Result<Pt, WkbError> {
        Ok(Pt::new(self.f64(le)?, self.f64(le)?))
    }

    /// A count, bounded by what the remaining bytes could hold (`min` bytes
    /// an element at least).
    fn count(&mut self, le: bool, min: usize) -> Result<usize, WkbError> {
        let n = self.u32(le)? as usize;
        if n.saturating_mul(min) > self.b.len() - self.at {
            return Err(WkbError::Invalid);
        }
        Ok(n)
    }

    fn line(&mut self, le: bool) -> Result<Line, WkbError> {
        let n = self.count(le, 16)?;
        (0..n).map(|_| self.pt(le)).collect()
    }

    /// One WKB geometry; `depth` bounds nested collections.
    fn geom(&mut self, depth: usize) -> Result<Geom, WkbError> {
        let le = match self.take(1)?[0] {
            0 => false,
            1 => true,
            _ => return Err(WkbError::Invalid),
        };
        let t = GeoType::of_code(self.u32(le)?).ok_or(WkbError::Invalid)?;
        Ok(match t {
            GeoType::Point => Geom::Point(self.pt(le)?),
            GeoType::LineString => Geom::Line(self.line(le)?),
            GeoType::Polygon => {
                let n = self.count(le, 4)?;
                Geom::Polygon((0..n).map(|_| self.line(le)).collect::<Result<_, _>>()?)
            }
            GeoType::MultiPoint => {
                let n = self.count(le, 21)?;
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    match self.geom(depth)? {
                        Geom::Point(p) => v.push(p),
                        _ => return Err(WkbError::Invalid),
                    }
                }
                Geom::MultiPoint(v)
            }
            GeoType::MultiLineString => {
                let n = self.count(le, 9)?;
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    match self.geom(depth)? {
                        Geom::Line(l) => v.push(l),
                        _ => return Err(WkbError::Invalid),
                    }
                }
                Geom::MultiLine(v)
            }
            GeoType::MultiPolygon => {
                let n = self.count(le, 9)?;
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    match self.geom(depth)? {
                        Geom::Polygon(p) => v.push(p),
                        _ => return Err(WkbError::Invalid),
                    }
                }
                Geom::MultiPolygon(v)
            }
            GeoType::Collection => {
                if depth == 0 {
                    return Err(WkbError::Invalid);
                }
                let n = self.count(le, 5)?;
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    v.push(self.geom(depth - 1)?);
                }
                Geom::Collection(v)
            }
            GeoType::Geometry => return Err(WkbError::Invalid),
        })
    }
}

/// How deep collections may nest.
const MAX_DEPTH: usize = 64;

/// Reads WKB: the geometry, and how many bytes it took.
pub(crate) fn read_wkb(b: &[u8]) -> Result<(Geom, usize), WkbError> {
    let mut r = Reader { b, at: 0 };
    let g = r.geom(MAX_DEPTH)?;
    Ok((g, r.at))
}

/// Reads a stored value: the SRID, then WKB with nothing after it.
pub(crate) fn read_stored(b: &[u8]) -> Result<Value, WkbError> {
    if b.len() < 4 {
        return Err(WkbError::Invalid);
    }
    let srid = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    let (geom, used) = read_wkb(&b[4..])?;
    if used != b.len() - 4 {
        return Err(WkbError::Invalid);
    }
    Ok(Value { srid, geom })
}

fn put_pt(out: &mut Vec<u8>, p: Pt) {
    out.extend_from_slice(&p.x.to_le_bytes());
    out.extend_from_slice(&p.y.to_le_bytes());
}

fn put_len(out: &mut Vec<u8>, n: usize) {
    out.extend_from_slice(&u32::try_from(n).unwrap_or(u32::MAX).to_le_bytes());
}

fn put_head(out: &mut Vec<u8>, t: GeoType) {
    out.push(1);
    out.extend_from_slice(&(t as u32).to_le_bytes());
}

fn put_line(out: &mut Vec<u8>, l: &[Pt]) {
    put_len(out, l.len());
    for p in l {
        put_pt(out, *p);
    }
}

fn put_poly(out: &mut Vec<u8>, p: &[Line]) {
    put_len(out, p.len());
    for r in p {
        put_line(out, r);
    }
}

/// Appends the little-endian WKB of `g`.
pub(crate) fn write_wkb(g: &Geom, out: &mut Vec<u8>) {
    put_head(out, g.ty());
    match g {
        Geom::Point(p) => put_pt(out, *p),
        Geom::Line(l) => put_line(out, l),
        Geom::Polygon(p) => put_poly(out, p),
        Geom::MultiPoint(ps) => {
            put_len(out, ps.len());
            for p in ps {
                put_head(out, GeoType::Point);
                put_pt(out, *p);
            }
        }
        Geom::MultiLine(ls) => {
            put_len(out, ls.len());
            for l in ls {
                put_head(out, GeoType::LineString);
                put_line(out, l);
            }
        }
        Geom::MultiPolygon(ps) => {
            put_len(out, ps.len());
            for p in ps {
                put_head(out, GeoType::Polygon);
                put_poly(out, p);
            }
        }
        Geom::Collection(gs) => {
            put_len(out, gs.len());
            for g in gs {
                write_wkb(g, out);
            }
        }
    }
}

/// The stored form of `v`.
pub(crate) fn stored(v: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(&v.srid.to_le_bytes());
    write_wkb(&v.geom, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_round_trip() {
        let v = Value {
            srid: 4326,
            geom: Geom::Collection(vec![
                Geom::Point(Pt::new(1.0, 2.0)),
                Geom::MultiPoint(vec![Pt::new(1.0, 1.0)]),
                Geom::Polygon(vec![vec![
                    Pt::new(0.0, 0.0),
                    Pt::new(1.0, 0.0),
                    Pt::new(1.0, 1.0),
                    Pt::new(0.0, 0.0),
                ]]),
            ]),
        };
        let b = stored(&v);
        assert_eq!(read_stored(&b).unwrap(), v);
        // The point of `POINT(1 2)` as both servers store it.
        let p = stored(&Value {
            srid: 0,
            geom: Geom::Point(Pt::new(1.0, 2.0)),
        });
        let hex: String = p.iter().fold(String::new(), |mut s, b| {
            use std::fmt::Write as _;
            let _ = write!(s, "{b:02X}");
            s
        });
        assert_eq!(hex, "000000000101000000000000000000F03F0000000000000040");
        assert!(read_stored(&p[..p.len() - 1]).is_err());
        let mut longer = p.clone();
        longer.push(0);
        assert!(read_stored(&longer).is_err());
    }

    #[test]
    fn big_endian_wkb_reads() {
        let mut b = vec![0u8];
        b.extend_from_slice(&1u32.to_be_bytes());
        b.extend_from_slice(&1.0f64.to_be_bytes());
        b.extend_from_slice(&2.0f64.to_be_bytes());
        let (g, n) = read_wkb(&b).unwrap();
        assert_eq!(g, Geom::Point(Pt::new(1.0, 2.0)));
        assert_eq!(n, 21);
    }
}
