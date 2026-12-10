//! MySQL 8.4's computations on a geographic reference system's ellipsoid:
//! the Andoyer inverse formula Boost.Geometry uses for `ST_Distance` and
//! `ST_Length` (as `sprig-geo`'s `mysql::andoyer_distance`, generalised
//! to any ellipsoid and angular unit), and `ST_Distance_Sphere`'s
//! haversine.

// The formula keeps Boost's one-letter names (d, k, l, h, g).
#![allow(clippy::many_single_char_names, clippy::excessive_precision)]

use super::model::Pt;

/// `ST_Distance_Sphere`'s default radius in metres for planar points.
pub(crate) const SPHERE_RADIUS: f64 = 6_370_986.0;
/// The degree as MySQL's systems state it (`UNIT["degree", ...]`).
#[cfg(test)]
const DEGREE: f64 = 0.017_453_292_519_943_278;

/// A geographic system: its ellipsoid, angular unit and axis order.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Ellipsoid {
    /// Semi-major axis in metres.
    pub(crate) a: f64,
    /// Inverse flattening.
    pub(crate) inv_f: f64,
    /// The angular unit in radians.
    pub(crate) unit: f64,
    /// Latitude is the first axis.
    pub(crate) lat_first: bool,
}

impl Ellipsoid {
    /// The mean radius `(2a + b) / 3`: `ST_Distance_Sphere`'s default for
    /// geographic points.
    pub(crate) fn mean_radius(&self) -> f64 {
        let b = self.a * (1.0 - 1.0 / self.inv_f);
        (2.0 * self.a + b) / 3.0
    }

    /// The geodesic distance in metres between two points held as
    /// (longitude, latitude) in the system's unit.
    pub(crate) fn distance(&self, p: Pt, q: Pt) -> f64 {
        let f = 1.0 / self.inv_f;
        let (lon1, lat1, lon2, lat2) = (
            p.x * self.unit,
            p.y * self.unit,
            q.x * self.unit,
            q.y * self.unit,
        );
        let equals =
            |a: f64, b: f64| (a - b).abs() <= f64::EPSILON * 1f64.max(a.abs()).max(b.abs());
        if equals(lon1, lon2) && equals(lat1, lat2) {
            return 0.0;
        }
        let dlon = lon2 - lon1;
        let cos_dlon = dlon.cos();
        let (sin_lat1, cos_lat1) = (lat1.sin(), lat1.cos());
        let (sin_lat2, cos_lat2) = (lat2.sin(), lat2.cos());
        let cos_d = (sin_lat1 * sin_lat2 + cos_lat1 * cos_lat2 * cos_dlon).clamp(-1.0, 1.0);
        let d = cos_d.acos();
        if d == 0.0 {
            return 0.0;
        }
        let sin_d = d.sin();
        let k = (sin_lat1 - sin_lat2) * (sin_lat1 - sin_lat2);
        let l = (sin_lat1 + sin_lat2) * (sin_lat1 + sin_lat2);
        let three_sin_d = 3.0 * sin_d;
        let one_minus_cos_d = 1.0 - cos_d;
        let one_plus_cos_d = 1.0 + cos_d;
        let h = if one_minus_cos_d == 0.0 {
            0.0
        } else {
            (d + three_sin_d) / one_minus_cos_d
        };
        let g = if one_plus_cos_d == 0.0 {
            0.0
        } else {
            (d - three_sin_d) / one_plus_cos_d
        };
        let dd = -(f / 4.0) * (h * k + g * l);
        self.a * (d + dd)
    }

    /// A line string's length: the sum of its segments' distances.
    pub(crate) fn line_length(&self, l: &[Pt]) -> f64 {
        l.windows(2).map(|w| self.distance(w[0], w[1])).sum()
    }
}

/// `ST_Distance_Sphere` of two points held as (longitude, latitude) in a
/// unit of `unit` radians.
pub(crate) fn haversine(p: Pt, q: Pt, radius: f64, unit: f64) -> f64 {
    let (lon1, lat1, lon2, lat2) = (p.x * unit, p.y * unit, q.x * unit, q.y * unit);
    let dlat = (lat2 - lat1) / 2.0;
    let dlon = (lon2 - lon1) / 2.0;
    let a = dlat.sin() * dlat.sin() + lat1.cos() * lat2.cos() * dlon.sin() * dlon.sin();
    2.0 * radius * a.sqrt().asin()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_numbers() {
        // mysql:8.4 (5 Dec 2026): ST_Distance of POINT(1 2) and POINT(3 4)
        // in SRID 4326 (latitude first), and ST_Distance_Sphere of
        // POINT(0,0) and POINT(1,1).
        let wgs84 = Ellipsoid {
            a: 6_378_137.0,
            inv_f: 298.257_223_563,
            unit: DEGREE,
            lat_first: true,
        };
        let d = wgs84.distance(Pt::new(2.0, 1.0), Pt::new(4.0, 3.0));
        assert!((d - 313_701.929_270_859_34).abs() < 1e-6, "{d}");
        let s = haversine(
            Pt::new(0.0, 0.0),
            Pt::new(1.0, 1.0),
            SPHERE_RADIUS,
            std::f64::consts::PI / 180.0,
        );
        assert!((s - 157_249.035_723_154_5).abs() < 1e-6, "{s}");
    }
}
