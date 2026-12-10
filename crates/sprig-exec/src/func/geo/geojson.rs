//! GeoJSON in and out, as each server writes and reads it (observed on
//! mysql:8.4 and mariadb:11.8):
//!
//! - `ST_AsGeoJSON(g [, maxdec [, options]])`: `{"type": "Point",
//!   "coordinates": [1.5, -2.0]}`. MySQL prints every whole number with
//!   `.0` (`-0` as `0.0`), MariaDB as is; option 1 adds `"bbox"`, options
//!   2 and 4 a `"crs"` (MySQL only, for an SRID other than 0). Coordinates
//!   go out as stored: longitude first.
//! - `ST_GeomFromGeoJSON(text [, options [, srid]])`: MySQL's SRID is 4326
//!   unless given, and it refuses what isn't GeoJSON (3070) or a third
//!   coordinate under option 1 (3073); MariaDB answers `NULL` and drops
//!   further coordinates.

use super::model::{Geom, Line, Poly, Pt};
use crate::func::json::J;

fn num_text(x: f64, maria: bool) -> String {
    if x == 0.0 {
        return if maria { "0" } else { "0.0" }.to_owned();
    }
    let s = crate::conv::fmt_double(x);
    if maria || s.contains(['.', 'e', 'n', 'i']) {
        s
    } else {
        format!("{s}.0")
    }
}

fn round(x: f64, dec: Option<u32>) -> f64 {
    match dec {
        Some(d) if d < 17 => {
            let f = 10f64.powi(d as i32);
            let r = (x * f).round() / f;
            if r.is_finite() { r } else { x }
        }
        _ => x,
    }
}

struct W {
    maria: bool,
    dec: Option<u32>,
}

impl W {
    fn pt(&self, p: Pt, out: &mut String) {
        out.push('[');
        out.push_str(&num_text(round(p.x, self.dec), self.maria));
        out.push_str(", ");
        out.push_str(&num_text(round(p.y, self.dec), self.maria));
        out.push(']');
    }

    fn line(&self, l: &[Pt], out: &mut String) {
        out.push('[');
        for (i, p) in l.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            self.pt(*p, out);
        }
        out.push(']');
    }

    fn poly(&self, p: &[Line], out: &mut String) {
        out.push('[');
        for (i, r) in p.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            self.line(r, out);
        }
        out.push(']');
    }

    fn coords(&self, g: &Geom, out: &mut String) {
        match g {
            Geom::Point(p) => self.pt(*p, out),
            Geom::Line(l) | Geom::MultiPoint(l) => self.line(l, out),
            Geom::Polygon(p) | Geom::MultiLine(p) => self.poly(p, out),
            Geom::MultiPolygon(ps) => {
                out.push('[');
                for (i, p) in ps.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    self.poly(p, out);
                }
                out.push(']');
            }
            Geom::Collection(_) => {}
        }
    }

    fn body(&self, g: &Geom, out: &mut String) {
        let name = match g {
            Geom::Point(_) => "Point",
            Geom::Line(_) => "LineString",
            Geom::Polygon(_) => "Polygon",
            Geom::MultiPoint(_) => "MultiPoint",
            Geom::MultiLine(_) => "MultiLineString",
            Geom::MultiPolygon(_) => "MultiPolygon",
            Geom::Collection(_) => "GeometryCollection",
        };
        out.push_str("\"type\": \"");
        out.push_str(name);
        out.push('"');
        if let Geom::Collection(gs) = g {
            out.push_str(", \"geometries\": [");
            for (i, x) in gs.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push('{');
                self.body(x, out);
                out.push('}');
            }
            out.push(']');
        } else {
            out.push_str(", \"coordinates\": ");
            self.coords(g, out);
        }
    }
}

/// `ST_AsGeoJSON`'s text.
pub(crate) fn write(g: &Geom, srid: u32, dec: Option<u32>, options: u32, maria: bool) -> String {
    let w = W { maria, dec };
    let mut out = String::from("{");
    if !maria && srid != 0 && options & 6 != 0 {
        let name = if options & 4 != 0 {
            format!("urn:ogc:def:crs:EPSG::{srid}")
        } else {
            format!("EPSG:{srid}")
        };
        out.push_str(&format!(
            "\"crs\": {{\"type\": \"name\", \"properties\": {{\"name\": \"{name}\"}}}}, "
        ));
    }
    if options & 1 != 0
        && let Some((x0, y0, x1, y1)) = g.bbox()
    {
        out.push_str("\"bbox\": [");
        let parts: Vec<String> = [x0, y0, x1, y1]
            .iter()
            .map(|v| num_text(round(*v, dec), maria))
            .collect();
        out.push_str(&parts.join(", "));
        out.push_str("], ");
    }
    w.body(g, &mut out);
    out.push('}');
    out
}

/// Why GeoJSON wasn't read.
pub(crate) enum Bad {
    /// MySQL's 3070 with its reason.
    Invalid(String),
    /// MySQL's 3073: a coordinate count other than 2.
    Dimensions(usize),
}

fn member<'a>(o: &'a [(String, J)], k: &str) -> Option<&'a J> {
    o.iter().find(|(n, _)| n == k).map(|(_, v)| v)
}

struct R {
    strict_dims: bool,
}

impl R {
    fn pt(&self, j: &J) -> Result<Pt, Bad> {
        let J::Arr(a) = j else {
            return Err(Bad::Invalid(
                "Member 'coordinates' must be of type 'array'".into(),
            ));
        };
        if a.len() < 2 {
            return Err(Bad::Invalid(
                "A Position must contain at least two numbers".into(),
            ));
        }
        if a.len() > 2 && self.strict_dims {
            return Err(Bad::Dimensions(a.len()));
        }
        let n = |v: &J| match v {
            J::Num(s) => s.parse::<f64>().ok(),
            _ => None,
        };
        match (n(&a[0]), n(&a[1])) {
            (Some(x), Some(y)) => Ok(Pt::new(x, y)),
            _ => Err(Bad::Invalid(
                "A Position must contain at least two numbers".into(),
            )),
        }
    }

    fn arr(j: &J) -> Result<&[J], Bad> {
        match j {
            J::Arr(a) => Ok(a),
            _ => Err(Bad::Invalid(
                "Member 'coordinates' must be of type 'array'".into(),
            )),
        }
    }

    fn line(&self, j: &J) -> Result<Line, Bad> {
        Self::arr(j)?.iter().map(|p| self.pt(p)).collect()
    }

    fn poly(&self, j: &J) -> Result<Poly, Bad> {
        Self::arr(j)?.iter().map(|r| self.line(r)).collect()
    }

    fn geom(&self, j: &J, depth: usize) -> Result<Geom, Bad> {
        let J::Obj(o) = j else {
            return Err(Bad::Invalid("object expected".into()));
        };
        let Some(J::Str(t)) = member(o, "type") else {
            return Err(Bad::Invalid("Missing required member 'type'".into()));
        };
        if t == "Feature" {
            let Some(g) = member(o, "geometry") else {
                return Err(Bad::Invalid("Missing required member 'geometry'".into()));
            };
            return self.geom(g, depth);
        }
        if t == "GeometryCollection" {
            let Some(J::Arr(gs)) = member(o, "geometries") else {
                return Err(Bad::Invalid("Missing required member 'geometries'".into()));
            };
            if depth == 0 {
                return Err(Bad::Invalid("nested too deep".into()));
            }
            return Ok(Geom::Collection(
                gs.iter()
                    .map(|g| self.geom(g, depth - 1))
                    .collect::<Result<_, _>>()?,
            ));
        }
        let Some(c) = member(o, "coordinates") else {
            return Err(Bad::Invalid("Missing required member 'coordinates'".into()));
        };
        Ok(match t.as_str() {
            "Point" => Geom::Point(self.pt(c)?),
            "LineString" => Geom::Line(self.line(c)?),
            "Polygon" => Geom::Polygon(self.poly(c)?),
            "MultiPoint" => Geom::MultiPoint(self.line(c)?),
            "MultiLineString" => Geom::MultiLine(self.poly(c)?),
            "MultiPolygon" => Geom::MultiPolygon(
                Self::arr(c)?
                    .iter()
                    .map(|p| self.poly(p))
                    .collect::<Result<_, _>>()?,
            ),
            other => {
                return Err(Bad::Invalid(format!("Invalid GeoJSON type '{other}'")));
            }
        })
    }
}

/// Reads GeoJSON; `strict_dims`: option 1, a third coordinate is refused.
pub(crate) fn read(text: &[u8], strict_dims: bool) -> Result<Geom, Bad> {
    let Some(j) = crate::func::json::parse(text) else {
        return Err(Bad::Invalid("not a JSON document".into()));
    };
    let g = R { strict_dims }.geom(&j, 64)?;
    if !g.finite() {
        return Err(Bad::Invalid("a coordinate isn't a finite number".into()));
    }
    Ok(g)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn written_as_each_server() {
        let g = Geom::Point(Pt::new(1.5, -2.0));
        assert_eq!(
            write(&g, 0, None, 0, false),
            r#"{"type": "Point", "coordinates": [1.5, -2.0]}"#
        );
        assert_eq!(
            write(&g, 0, None, 0, true),
            r#"{"type": "Point", "coordinates": [1.5, -2]}"#
        );
        let p = Geom::Polygon(vec![vec![
            Pt::new(0.0, 0.0),
            Pt::new(1.0, 0.0),
            Pt::new(1.0, 1.0),
            Pt::new(0.0, 0.0),
        ]]);
        assert_eq!(
            write(&p, 0, Some(2), 1, false),
            r#"{"bbox": [0.0, 0.0, 1.0, 1.0], "type": "Polygon", "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 0.0]]]}"#
        );
        assert_eq!(
            write(&Geom::Point(Pt::new(2.0, 1.0)), 4326, Some(5), 2, false),
            r#"{"crs": {"type": "name", "properties": {"name": "EPSG:4326"}}, "type": "Point", "coordinates": [2.0, 1.0]}"#
        );
        assert_eq!(
            write(
                &Geom::Point(Pt::new(1.234_567_89, 2.0)),
                0,
                Some(3),
                0,
                false
            ),
            r#"{"type": "Point", "coordinates": [1.235, 2.0]}"#
        );
        assert!(matches!(
            read(br#"{"type":"Point","coordinates":[1,2,3]}"#, true),
            Err(Bad::Dimensions(3))
        ));
        assert!(matches!(
            read(br#"{"type":"Point","coordinates":[1,2,3]}"#, false),
            Ok(Geom::Point(_))
        ));
    }
}
