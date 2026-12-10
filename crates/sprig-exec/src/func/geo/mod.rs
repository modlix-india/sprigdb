//! The spatial functions (SE1850–SE1857): geometry values in the servers'
//! stored form (SRID + WKB, [`model`]), read and written as WKT ([`wkt`])
//! and WKB, measured and compared on the plane ([`alg`]) and, on MySQL,
//! on the ellipsoid of a geographic reference system ([`geodesy`]).
//!
//! The two servers part in many places, each followed on its own port
//! (observed on mysql:8.4 and mariadb:11.8):
//! - MySQL refuses what is no geometry (3037), a geometry of the wrong
//!   type (3516), an unknown SRID (3548) and two SRIDs in one call (3033);
//!   MariaDB answers `NULL`, ignores the SRIDs, and refuses an argument
//!   that is neither a geometry nor a binary string when the statement is
//!   prepared (4079).
//! - MySQL reads and writes a geographic system's coordinates in its axis
//!   order (latitude first for SRID 4326) and keeps longitude in X; it
//!   measures there on the ellipsoid. MariaDB is planar everywhere.

pub(crate) mod alg;
mod geodesy;
mod geojson;
pub(crate) mod model;
mod srs;
pub(crate) mod wkt;

use bytes::Bytes;
use sprig_engine::keys::collation::Collation;
use sprig_engine::row::Value;

use self::model::{GeoType, Geom, Pt};
use super::{arity, take};
use crate::error::{Result, SqlError};
use crate::expr::{Env, Node};
use crate::session::Ctx;
use crate::types::{Derivation, ExprType, Kind};

/// The function names this module serves (upper case). MySQL-only and
/// MariaDB-only names are checked in [`build`].
pub(crate) const NAMES: &[&str] = &[
    "ST_GEOMFROMTEXT",
    "ST_GEOMETRYFROMTEXT",
    "ST_POINTFROMTEXT",
    "ST_LINEFROMTEXT",
    "ST_LINESTRINGFROMTEXT",
    "ST_POLYFROMTEXT",
    "ST_POLYGONFROMTEXT",
    "ST_MPOINTFROMTEXT",
    "ST_MULTIPOINTFROMTEXT",
    "ST_MLINEFROMTEXT",
    "ST_MULTILINESTRINGFROMTEXT",
    "ST_MPOLYFROMTEXT",
    "ST_MULTIPOLYGONFROMTEXT",
    "ST_GEOMCOLLFROMTEXT",
    "ST_GEOMCOLLFROMTXT",
    "ST_GEOMETRYCOLLECTIONFROMTEXT",
    "ST_GEOMFROMWKB",
    "ST_GEOMETRYFROMWKB",
    "ST_POINTFROMWKB",
    "ST_LINEFROMWKB",
    "ST_LINESTRINGFROMWKB",
    "ST_POLYFROMWKB",
    "ST_POLYGONFROMWKB",
    "ST_MPOINTFROMWKB",
    "ST_MULTIPOINTFROMWKB",
    "ST_MLINEFROMWKB",
    "ST_MULTILINESTRINGFROMWKB",
    "ST_MPOLYFROMWKB",
    "ST_MULTIPOLYGONFROMWKB",
    "ST_GEOMCOLLFROMWKB",
    "ST_GEOMETRYCOLLECTIONFROMWKB",
    "POINT",
    "LINESTRING",
    "POLYGON",
    "MULTIPOINT",
    "MULTILINESTRING",
    "MULTIPOLYGON",
    "GEOMETRYCOLLECTION",
    "GEOMCOLLECTION",
    "ST_ASTEXT",
    "ST_ASWKT",
    "ST_ASBINARY",
    "ST_ASWKB",
    "ST_SRID",
    "ST_X",
    "ST_Y",
    "ST_LATITUDE",
    "ST_LONGITUDE",
    "ST_GEOMETRYTYPE",
    "ST_DIMENSION",
    "ST_ISEMPTY",
    "ST_ISSIMPLE",
    "ST_ISCLOSED",
    "ST_ISVALID",
    "ST_ENVELOPE",
    "ST_CENTROID",
    "ST_NUMPOINTS",
    "ST_POINTN",
    "ST_STARTPOINT",
    "ST_ENDPOINT",
    "ST_EXTERIORRING",
    "ST_NUMINTERIORRINGS",
    "ST_NUMINTERIORRING",
    "ST_INTERIORRINGN",
    "ST_NUMGEOMETRIES",
    "ST_GEOMETRYN",
    "ST_LENGTH",
    "ST_AREA",
    "ST_DISTANCE",
    "ST_DISTANCE_SPHERE",
    "ST_CONTAINS",
    "ST_WITHIN",
    "ST_INTERSECTS",
    "ST_DISJOINT",
    "ST_TOUCHES",
    "ST_EQUALS",
    "ST_CROSSES",
    "ST_OVERLAPS",
    "MBRCONTAINS",
    "MBRWITHIN",
    "MBRINTERSECTS",
    "MBRDISJOINT",
    "MBRTOUCHES",
    "MBREQUALS",
    "MBROVERLAPS",
    "MBRCOVERS",
    "MBRCOVEREDBY",
    "ST_ASGEOJSON",
    "ST_GEOMFROMGEOJSON",
];

/// Spatial functions both servers have that the engine doesn't compute
/// yet: refused as such (39960), not as unknown functions.
const NOT_BUILT: &[&str] = &[
    "ST_BUFFER",
    "ST_BUFFER_STRATEGY",
    "ST_UNION",
    "ST_INTERSECTION",
    "ST_DIFFERENCE",
    "ST_SYMDIFFERENCE",
    "ST_CONVEXHULL",
    "ST_SIMPLIFY",
    "ST_RELATE",
    "ST_ISRING",
    "ST_POINTONSURFACE",
    "ST_BOUNDARY",
    "ST_VALIDATE",
    "ST_MAKEENVELOPE",
    "ST_TRANSFORM",
    "ST_GEOHASH",
    "ST_LATFROMGEOHASH",
    "ST_LONGFROMGEOHASH",
    "ST_POINTFROMGEOHASH",
    "ST_FRECHETDISTANCE",
    "ST_HAUSDORFFDISTANCE",
    "ST_LINEINTERPOLATEPOINT",
    "ST_LINEINTERPOLATEPOINTS",
    "ST_POINTATDISTANCE",
    "ST_SWAPXY",
    "ST_COLLECT",
    "ST_COLLECTIONEXTRACT",
    "ST_ISVALIDDETAIL",
];

/// Names only MySQL has.
const MYSQL_ONLY: &[&str] = &[
    "ST_LATITUDE",
    "ST_LONGITUDE",
    "ST_ISVALID",
    "MBRCOVERS",
    "MBRCOVEREDBY",
    "GEOMCOLLECTION",
];

/// The old names without `ST_` that MariaDB still has.
const MARIA_ALIASES: &[(&str, &str)] = &[
    ("GEOMFROMTEXT", "ST_GEOMFROMTEXT"),
    ("GEOMETRYFROMTEXT", "ST_GEOMETRYFROMTEXT"),
    ("POINTFROMTEXT", "ST_POINTFROMTEXT"),
    ("LINEFROMTEXT", "ST_LINEFROMTEXT"),
    ("LINESTRINGFROMTEXT", "ST_LINESTRINGFROMTEXT"),
    ("POLYFROMTEXT", "ST_POLYFROMTEXT"),
    ("POLYGONFROMTEXT", "ST_POLYGONFROMTEXT"),
    ("MPOINTFROMTEXT", "ST_MPOINTFROMTEXT"),
    ("MULTIPOINTFROMTEXT", "ST_MULTIPOINTFROMTEXT"),
    ("MLINEFROMTEXT", "ST_MLINEFROMTEXT"),
    ("MULTILINESTRINGFROMTEXT", "ST_MULTILINESTRINGFROMTEXT"),
    ("MPOLYFROMTEXT", "ST_MPOLYFROMTEXT"),
    ("MULTIPOLYGONFROMTEXT", "ST_MULTIPOLYGONFROMTEXT"),
    ("GEOMCOLLFROMTEXT", "ST_GEOMCOLLFROMTEXT"),
    (
        "GEOMETRYCOLLECTIONFROMTEXT",
        "ST_GEOMETRYCOLLECTIONFROMTEXT",
    ),
    ("GEOMFROMWKB", "ST_GEOMFROMWKB"),
    ("GEOMETRYFROMWKB", "ST_GEOMETRYFROMWKB"),
    ("POINTFROMWKB", "ST_POINTFROMWKB"),
    ("LINEFROMWKB", "ST_LINEFROMWKB"),
    ("POLYFROMWKB", "ST_POLYFROMWKB"),
    ("MPOINTFROMWKB", "ST_MPOINTFROMWKB"),
    ("MLINEFROMWKB", "ST_MLINEFROMWKB"),
    ("MPOLYFROMWKB", "ST_MPOLYFROMWKB"),
    ("GEOMCOLLFROMWKB", "ST_GEOMCOLLFROMWKB"),
    ("ASTEXT", "ST_ASTEXT"),
    ("ASWKT", "ST_ASWKT"),
    ("ASBINARY", "ST_ASBINARY"),
    ("ASWKB", "ST_ASWKB"),
    ("SRID", "ST_SRID"),
    ("X", "ST_X"),
    ("Y", "ST_Y"),
    ("GEOMETRYTYPE", "ST_GEOMETRYTYPE"),
    ("DIMENSION", "ST_DIMENSION"),
    ("ISEMPTY", "ST_ISEMPTY"),
    ("ISSIMPLE", "ST_ISSIMPLE"),
    ("ISCLOSED", "ST_ISCLOSED"),
    ("ENVELOPE", "ST_ENVELOPE"),
    ("CENTROID", "ST_CENTROID"),
    ("NUMPOINTS", "ST_NUMPOINTS"),
    ("POINTN", "ST_POINTN"),
    ("STARTPOINT", "ST_STARTPOINT"),
    ("ENDPOINT", "ST_ENDPOINT"),
    ("EXTERIORRING", "ST_EXTERIORRING"),
    ("NUMINTERIORRINGS", "ST_NUMINTERIORRINGS"),
    ("INTERIORRINGN", "ST_INTERIORRINGN"),
    ("NUMGEOMETRIES", "ST_NUMGEOMETRIES"),
    ("GEOMETRYN", "ST_GEOMETRYN"),
    ("GLENGTH", "ST_LENGTH"),
    ("AREA", "ST_AREA"),
    ("CONTAINS", "ST_CONTAINS"),
    ("WITHIN", "ST_WITHIN"),
    ("INTERSECTS", "ST_INTERSECTS"),
    ("DISJOINT", "ST_DISJOINT"),
    ("TOUCHES", "ST_TOUCHES"),
    ("EQUALS", "ST_EQUALS"),
    ("CROSSES", "ST_CROSSES"),
    ("OVERLAPS", "ST_OVERLAPS"),
];

/// Whether `name` is a spatial function this module answers for on a
/// server (`maria`): one it computes, or one it refuses as not built.
pub(crate) fn serves(name: &str, maria: bool) -> bool {
    let name = canonical(name, maria);
    (NAMES.contains(&name) && !(maria && MYSQL_ONLY.contains(&name))) || NOT_BUILT.contains(&name)
}

fn canonical(name: &str, maria: bool) -> &str {
    if maria && let Some((_, to)) = MARIA_ALIASES.iter().find(|(a, _)| *a == name) {
        return to;
    }
    name
}

/// The type of a geometry value: a binary string of up to 4 GiB that the
/// servers type as `GEOMETRY`.
#[must_use]
pub fn geometry_type(sub: GeoType) -> ExprType {
    ExprType {
        geom: Some(sub),
        dec: 0,
        ..ExprType::string(u32::MAX, Collation::Binary, Derivation::Implicit)
    }
    .nullable()
}

/// Text answers (`ST_AsText`, `ST_GeometryType`): long text in the
/// connection's collation.
fn text_type(env: Env<'_>) -> ExprType {
    // Reported as MySQL's 268,435,456 bytes and MariaDB's 4 GiB.
    let chars = if env.maria() {
        crate::types::JSON_TEXT_LEN
    } else {
        1 << 26
    };
    ExprType::string(chars, env.conn(), Derivation::Coercible).nullable()
}

fn bytes_type(env: Env<'_>) -> ExprType {
    ExprType {
        dec: if env.maria() {
            0
        } else {
            crate::types::NOT_FIXED
        },
        ..ExprType::string(u32::MAX, Collation::Binary, Derivation::Coercible)
    }
    .nullable()
}

fn int_type(env: Env<'_>, len: u32) -> ExprType {
    ExprType {
        // MariaDB sends a LONG, MySQL a LONGLONG.
        width: if env.maria() { 4 } else { 8 },
        ..ExprType::int(len, false)
    }
    .nullable()
}

fn double_type() -> ExprType {
    ExprType::double().nullable()
}

/// The name a message gives a function: MySQL's is the call's, in lower
/// case; MariaDB's the function's own (`st_geometryfromtext` for
/// `ST_GeomFromText`).
fn msg_name(name: &str, maria: bool) -> String {
    let l = name.to_ascii_lowercase();
    if maria && let Some(rest) = l.strip_prefix("st_geomfrom") {
        return format!("st_geometryfrom{rest}");
    }
    l
}

/// 3037.
fn invalid(f: &str) -> SqlError {
    SqlError::new(
        3037,
        "22023",
        format!("Invalid GIS data provided to function {f}."),
    )
}

/// 3516.
fn unexpected(what: &str, got: GeoType, f: &str) -> SqlError {
    SqlError::new(
        3516,
        "22S01",
        format!(
            "{what} value is a geometry of unexpected type {} in {f}.",
            got.type_name(false)
        ),
    )
}

/// 3548.
fn no_srs(srid: u64) -> SqlError {
    SqlError::new(
        3548,
        "SR001",
        format!("There's no spatial reference system with SRID {srid}."),
    )
}

/// 3033.
fn mixed_srids(f: &str, a: u32, b: u32) -> SqlError {
    SqlError::new(
        3033,
        "HY000",
        format!(
            "Binary geometry function {f} given two geometries of different srids: {a} and {b}, which should have been identical."
        ),
    )
}

fn geographic_refused(f: &str, srid: u32) -> SqlError {
    SqlError::unsupported(&format!(
        "{f} on a geographic spatial reference system (SRID {srid})"
    ))
}

/// What MySQL knows of an SRID.
#[derive(Debug, Clone, Copy)]
enum Srs {
    /// SRID 0 or a projected system: the plane.
    Planar,
    /// A geographic system.
    Geographic(geodesy::Ellipsoid),
}

/// MySQL's reference system of `srid`, if it has one.
fn srs(srid: u64) -> Option<Srs> {
    if srid == 0 {
        return Some(Srs::Planar);
    }
    let s = u32::try_from(srid).ok()?;
    if srs::PROJECTED.binary_search(&s).is_ok() {
        return Some(Srs::Planar);
    }
    srs::GEOGRAPHIC
        .iter()
        .find(|g| g.0 == s)
        .map(|&(_, a, inv_f, unit, lat_first)| {
            Srs::Geographic(geodesy::Ellipsoid {
                a,
                inv_f,
                unit,
                lat_first,
            })
        })
}

/// The ellipsoid of a value's SRID on MySQL, when it is geographic.
fn geographic(srid: u32, maria: bool) -> Option<geodesy::Ellipsoid> {
    if maria {
        return None;
    }
    match srs(u64::from(srid)) {
        Some(Srs::Geographic(e)) => Some(e),
        _ => None,
    }
}

/// Swaps X and Y.
fn swapped(mut g: Geom) -> Geom {
    g.map_points(&|p| Pt::new(p.y, p.x));
    g
}

/// MariaDB refuses, when the statement is prepared, a geometry argument
/// of a type that can hold none.
fn maria_check(name: &str, args: &[&Node], env: Env<'_>) -> Result<()> {
    if !env.maria() {
        return Ok(());
    }
    for a in args {
        let t = &a.ty;
        let ok = t.kind == Kind::Null
            || t.geom.is_some()
            || (t.kind == Kind::Str && t.coll == Collation::Binary && t.fbt.is_none());
        if !ok {
            return Err(SqlError::new(
                4079,
                "HY000",
                format!(
                    "Illegal parameter data type {} for operation '{}'",
                    crate::expr::cmp::type_word(t),
                    msg_name(name, true)
                ),
            ));
        }
    }
    Ok(())
}

/// Reads a geometry argument. `None` is `NULL` (and MariaDB's answer for
/// bytes that hold no geometry).
fn read(v: &Value, f: &str, maria: bool) -> Result<Option<model::Value>> {
    match v {
        Value::Null => Ok(None),
        Value::Bytes(b) | Value::Str(b) => match model::read_stored(b) {
            Ok(g) if g.geom.finite() => Ok(Some(g)),
            _ if maria => Ok(None),
            _ => Err(invalid(f)),
        },
        _ if maria => Ok(None),
        _ => Err(invalid(f)),
    }
}

fn out(v: &model::Value) -> Value {
    Value::Bytes(Bytes::from(model::stored(v)))
}

fn geo_value(srid: u32, geom: Geom) -> Value {
    out(&model::Value { srid, geom })
}

/// An integer argument (an SRID, an index): `None` is `NULL`.
fn int_arg(ctx: &mut Ctx<'_>, v: &Value) -> Option<i64> {
    let d = crate::conv::to_f64(ctx, v)?;
    Some(match v {
        Value::Int(i) => *i,
        Value::UInt(u) => i64::try_from(*u).unwrap_or(i64::MAX),
        _ => d.round() as i64,
    })
}

/// An SRID argument as the server takes it: MySQL refuses one outside
/// `u32` (1690) or unknown (3548); MariaDB keeps the low 32 bits.
fn srid_arg(ctx: &mut Ctx<'_>, v: &Value, f: &str) -> Result<Option<u32>> {
    // MariaDB reads a NULL SRID as 0.
    let Some(n) = int_arg(ctx, v) else {
        return Ok(ctx.maria().then_some(0));
    };
    if ctx.maria() {
        return Ok(Some(n as u32));
    }
    if n < 0 || n > i64::from(u32::MAX) {
        return Err(SqlError::new(
            1690,
            "22003",
            format!("SRID value is out of range in '{f}'"),
        ));
    }
    let n = n as u64;
    if srs(n).is_none() {
        return Err(no_srs(n));
    }
    Ok(Some(n as u32))
}

/// The axis order an `options` argument asks for: `Some(true)` latitude
/// first, `Some(false)` longitude first, `None` the system's own.
fn axis_option(v: &Value) -> Option<bool> {
    let (Value::Str(b) | Value::Bytes(b)) = v else {
        return None;
    };
    let s = String::from_utf8_lossy(b).to_ascii_lowercase();
    s.split(',').find_map(|kv| {
        let (k, val) = kv.split_once('=')?;
        if k.trim() != "axis-order" {
            return None;
        }
        match val.trim() {
            "lat-long" => Some(true),
            "long-lat" => Some(false),
            _ => None,
        }
    })
}

/// MySQL's range checks of a geographic geometry's coordinates (held as
/// longitude in X), in the system's unit.
fn check_range(g: &Geom, e: &geodesy::Ellipsoid, f: &str) -> Result<()> {
    let half = std::f64::consts::PI / e.unit;
    let quarter = half / 2.0;
    let mut bad: Option<SqlError> = None;
    g.for_each_point(&mut |p| {
        if bad.is_some() {
            return;
        }
        if p.x <= -half || p.x > half {
            bad = Some(SqlError::new(
                3616,
                "22S02",
                format!(
                    "Longitude {:.6} is out of range in function {f}. It must be within ({:.6}, {:.6}].",
                    p.x, -half, half
                ),
            ));
        } else if p.y < -quarter || p.y > quarter {
            bad = Some(SqlError::new(
                3617,
                "22S03",
                format!(
                    "Latitude {:.6} is out of range in function {f}. It must be within [{:.6}, {:.6}].",
                    p.y, -quarter, quarter
                ),
            ));
        }
    });
    bad.map_or(Ok(()), Err)
}

/// The expected type of a `...FromText` / `...FromWKB` name.
fn family(name: &str) -> (bool, Option<GeoType>, &'static str) {
    let wkb = name.ends_with("WKB");
    let stem = name
        .trim_start_matches("ST_")
        .trim_end_matches("FROMTEXT")
        .trim_end_matches("FROMTXT")
        .trim_end_matches("FROMWKB");
    let (t, what) = match stem {
        "POINT" => (Some(GeoType::Point), "POINT"),
        "LINE" | "LINESTRING" => (Some(GeoType::LineString), "LINESTRING"),
        "POLY" | "POLYGON" => (Some(GeoType::Polygon), "POLYGON"),
        "MPOINT" | "MULTIPOINT" => (Some(GeoType::MultiPoint), "MULTIPOINT"),
        "MLINE" | "MULTILINESTRING" => (Some(GeoType::MultiLineString), "MULTILINESTRING"),
        "MPOLY" | "MULTIPOLYGON" => (Some(GeoType::MultiPolygon), "MULTIPOLYGON"),
        "GEOMCOLL" | "GEOMETRYCOLLECTION" => (Some(GeoType::Collection), "GEOMCOLLECTION"),
        _ => (None, "GEOMETRY"),
    };
    (wkb, t, what)
}

/// `ST_GeomFromText` and `ST_GeomFromWKB` and their typed twins.
fn from_input(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    arity(name, &nodes, 1, if maria { 2 } else { 3 })?;
    let (wkb, want, what) = family(name);
    if maria && wkb {
        maria_check(name, &[&nodes[0]], env)?;
    } else if maria && !matches!(nodes[0].ty.kind, Kind::Str | Kind::Null) {
        // Text constructors take strings (4079 for a number or date).
        return Err(SqlError::new(
            4079,
            "HY000",
            format!(
                "Illegal parameter data type {} for operation '{}'",
                crate::expr::cmp::type_word(&nodes[0].ty),
                msg_name(name, true)
            ),
        ));
    }
    let f = msg_name(name, maria);
    let sub = if maria {
        GeoType::Geometry
    } else {
        want.unwrap_or(GeoType::Geometry)
    };
    let mut it = nodes.into_iter();
    let (Some(src), srid_n, opt_n) = (it.next(), it.next(), it.next()) else {
        return Err(SqlError::param_count(name));
    };
    let wkt_rules = wkt::Rules { maria };
    Ok(Node::new(
        geometry_type(sub),
        name.to_ascii_lowercase(),
        move |ctx, row| {
            let v = src.eval(ctx, row)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let srid = match &srid_n {
                Some(n) => {
                    let sv = n.eval(ctx, row)?;
                    match srid_arg(ctx, &sv, &f)? {
                        Some(s) => s,
                        None => return Ok(Value::Null),
                    }
                }
                None => 0,
            };
            let axis = match &opt_n {
                Some(n) => {
                    let o = n.eval(ctx, row)?;
                    if o.is_null() {
                        return Ok(Value::Null);
                    }
                    axis_option(&o)
                }
                None => None,
            };
            let geom = if wkb {
                let b: &[u8] = match &v {
                    Value::Bytes(b) | Value::Str(b) => b,
                    _ if maria => return Ok(Value::Null),
                    _ => return Err(invalid(&f)),
                };
                match model::read_wkb(b) {
                    Ok((g, used)) if (maria || used == b.len()) && g.finite() => g,
                    _ if maria => return Ok(Value::Null),
                    _ => return Err(invalid(&f)),
                }
            } else {
                let text = match &v {
                    Value::Bytes(b) | Value::Str(b) => b.clone(),
                    other => match crate::conv::to_text(other, &src.ty, maria) {
                        Some(t) => t,
                        None => return Ok(Value::Null),
                    },
                };
                match wkt::parse(&text, wkt_rules) {
                    Some(g) => g,
                    None if maria => return Ok(Value::Null),
                    None => return Err(invalid(&f)),
                }
            };
            if !maria
                && let Some(t) = want
                && geom.ty() != t
            {
                let kind = if wkb { "WKB" } else { "WKT" };
                return Err(SqlError::new(
                    3516,
                    "22S01",
                    format!(
                        "{kind} value is a geometry of unexpected type {} in {f}.",
                        geom.ty().type_name(false)
                    ),
                ));
            }
            let _ = what;
            let mut geom = geom;
            if let Some(e) = geographic(srid, maria) {
                if axis.unwrap_or(e.lat_first) {
                    geom = swapped(geom);
                }
                check_range(&geom, &e, &f)?;
            }
            Ok(geo_value(srid, geom))
        },
    ))
}

/// `POINT(x, y)`.
fn point(nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let [x, y] = take("POINT", nodes)?;
    let _ = env;
    Ok(Node::new(
        geometry_type(GeoType::Point),
        "point",
        move |ctx, row| {
            let a = x.eval(ctx, row)?;
            let b = y.eval(ctx, row)?;
            let (Some(a), Some(b)) = (crate::conv::to_f64(ctx, &a), crate::conv::to_f64(ctx, &b))
            else {
                return Ok(Value::Null);
            };
            Ok(geo_value(0, Geom::Point(Pt::new(a, b))))
        },
    ))
}

/// `LINESTRING(...)`, `POLYGON(...)` and the collections built of
/// geometry arguments.
fn compose(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    let collection = name == "GEOMETRYCOLLECTION" || name == "GEOMCOLLECTION";
    if nodes.is_empty() && maria {
        return Err(SqlError::no_function(name));
    }
    if nodes.is_empty() && !collection {
        return Err(SqlError::new(
            1064,
            "42000",
            "You have an error in your SQL syntax",
        ));
    }
    {
        let refs: Vec<&Node> = nodes.iter().collect();
        maria_check(name, &refs, env)?;
    }
    let sub = match name {
        "LINESTRING" => GeoType::LineString,
        "POLYGON" => GeoType::Polygon,
        "MULTIPOINT" => GeoType::MultiPoint,
        "MULTILINESTRING" => GeoType::MultiLineString,
        "MULTIPOLYGON" => GeoType::MultiPolygon,
        _ => GeoType::Collection,
    };
    let f = name.to_ascii_lowercase();
    Ok(Node::new(geometry_type(sub), f.clone(), move |ctx, row| {
        let mut parts = Vec::with_capacity(nodes.len());
        let mut srid = 0;
        for (i, n) in nodes.iter().enumerate() {
            let v = n.eval(ctx, row)?;
            let g = match &v {
                Value::Bytes(b) | Value::Str(b) => match model::read_stored(b) {
                    Ok(g) => g,
                    Err(_) if maria => return Ok(Value::Null),
                    Err(_) => return Err(invalid(&f)),
                },
                Value::Null => {
                    return Err(SqlError::new(
                        1367,
                        "22007",
                        "Illegal non geometric 'NULL' value found during parsing",
                    ));
                }
                other => {
                    let text = crate::conv::to_text(other, &n.ty, maria)
                        .map(|b| String::from_utf8_lossy(&b).into_owned())
                        .unwrap_or_default();
                    return Err(SqlError::new(
                        1367,
                        "22007",
                        format!("Illegal non geometric '{text}' value found during parsing"),
                    ));
                }
            };
            if i == 0 {
                srid = g.srid;
            }
            parts.push(g.geom);
        }
        let wrong = || -> Result<Value> {
            if maria {
                Ok(Value::Null)
            } else {
                Err(SqlError::new(
                    1210,
                    "HY000",
                    format!("Incorrect arguments to {f}"),
                ))
            }
        };
        let geom = match sub {
            GeoType::LineString | GeoType::MultiPoint => {
                let mut pts = Vec::with_capacity(parts.len());
                for p in parts {
                    match p {
                        Geom::Point(q) => pts.push(q),
                        _ => return wrong(),
                    }
                }
                if sub == GeoType::LineString {
                    if pts.len() < 2 && !maria {
                        return Err(invalid(&f));
                    }
                    Geom::Line(pts)
                } else {
                    Geom::MultiPoint(pts)
                }
            }
            GeoType::Polygon | GeoType::MultiLineString => {
                let mut ls = Vec::with_capacity(parts.len());
                for p in parts {
                    match p {
                        Geom::Line(l) => ls.push(l),
                        _ => return wrong(),
                    }
                }
                if sub == GeoType::Polygon {
                    if ls.iter().any(|r| r.len() < 4 || r.first() != r.last()) {
                        if maria {
                            return Ok(Value::Null);
                        }
                        return Err(invalid(&f));
                    }
                    Geom::Polygon(ls)
                } else {
                    Geom::MultiLine(ls)
                }
            }
            GeoType::MultiPolygon => {
                let mut ps = Vec::with_capacity(parts.len());
                for p in parts {
                    match p {
                        Geom::Polygon(q) => ps.push(q),
                        _ => return wrong(),
                    }
                }
                Geom::MultiPolygon(ps)
            }
            _ => Geom::Collection(parts),
        };
        Ok(geo_value(srid, geom))
    }))
}

/// One geometry argument in, one value out.
fn unary(
    name: &str,
    nodes: Vec<Node>,
    env: Env<'_>,
    ty: ExprType,
    f: impl Fn(&mut Ctx<'_>, &model::Value, &str, bool) -> Result<Value> + Send + Sync + 'static,
) -> Result<Node> {
    let [a] = take(name, nodes)?;
    maria_check(name, &[&a], env)?;
    let maria = env.maria();
    let fname = msg_name(name, maria);
    Ok(Node::new(ty, name.to_ascii_lowercase(), move |ctx, row| {
        let v = a.eval(ctx, row)?;
        match read(&v, &fname, maria)? {
            Some(g) => f(ctx, &g, &fname, maria),
            None => Ok(Value::Null),
        }
    }))
}

/// Two geometry arguments: `f` gets both (same SRID on MySQL).
fn binary(
    name: &str,
    nodes: Vec<Node>,
    env: Env<'_>,
    ty: ExprType,
    f: impl Fn(&mut Ctx<'_>, &model::Value, &model::Value, &str, bool) -> Result<Value>
    + Send
    + Sync
    + 'static,
) -> Result<Node> {
    let [a, b] = take(name, nodes)?;
    maria_check(name, &[&a, &b], env)?;
    let maria = env.maria();
    let fname = msg_name(name, maria);
    Ok(Node::new(ty, name.to_ascii_lowercase(), move |ctx, row| {
        let va = a.eval(ctx, row)?;
        let vb = b.eval(ctx, row)?;
        let ga = read(&va, &fname, maria)?;
        let gb = read(&vb, &fname, maria)?;
        let (Some(ga), Some(gb)) = (ga, gb) else {
            return Ok(Value::Null);
        };
        if !maria && ga.srid != gb.srid {
            return Err(mixed_srids(&fname, ga.srid, gb.srid));
        }
        f(ctx, &ga, &gb, &fname, maria)
    }))
}

fn int(v: bool) -> Value {
    Value::Int(i64::from(v))
}

/// The relation predicates.
fn relation(
    name: &str,
    ga: &model::Value,
    gb: &model::Value,
    f: &str,
    maria: bool,
) -> Result<Value> {
    if geographic(ga.srid, maria).is_some() {
        // Points against points are the same on the ellipsoid as on the
        // plane; a line or polygon has geodesic edges, which the plane
        // doesn't follow: refused (SE1856).
        let pointy = |g: &Geom| matches!(g, Geom::Point(_) | Geom::MultiPoint(_));
        if !(pointy(&ga.geom) && pointy(&gb.geom)) {
            return Err(geographic_refused(f, ga.srid));
        }
    }
    let (a, b) = (&ga.geom, &gb.geom);
    if a.is_empty() || b.is_empty() {
        return Ok(match name {
            "ST_DISJOINT" => int(true),
            _ if maria => int(false),
            "ST_INTERSECTS" | "ST_CONTAINS" | "ST_WITHIN" | "ST_EQUALS" | "ST_TOUCHES" => {
                int(false)
            }
            _ => Value::Null,
        });
    }
    let m = alg::relate(a, b);
    let t = |m: alg::Matrix| {
        let mut x = m;
        std::mem::swap(&mut x.dim_a, &mut x.dim_b);
        let mut mm = [[false; 3]; 3];
        for (i, row) in mm.iter_mut().enumerate() {
            for (j, c) in row.iter_mut().enumerate() {
                *c = m.m[j][i];
            }
        }
        x.m = mm;
        x
    };
    let mt = t(m);
    let (da, db) = (m.dim_a, m.dim_b);
    Ok(match name {
        "ST_INTERSECTS" => int(m.intersects()),
        "ST_DISJOINT" => int(!m.intersects()),
        "ST_CONTAINS" if maria => int(mt.covered_by()),
        "ST_CONTAINS" => int(mt.within()),
        "ST_WITHIN" if maria => int(m.covered_by()),
        "ST_WITHIN" => int(m.within()),
        "ST_EQUALS" => int(m.equals()),
        "ST_TOUCHES" => {
            if da == 0 && db == 0 {
                if maria { int(false) } else { Value::Null }
            } else {
                int(m.touches())
            }
        }
        "ST_CROSSES" => {
            if !(da < db || (da == 1 && db == 1)) {
                Value::Null
            } else if maria {
                int(m.intersects() && !m.covered_by() && !mt.covered_by())
            } else if da == 1 && db == 1 {
                int(m.ii_dim == 0)
            } else {
                int(m.m[0][0] && m.m[0][2])
            }
        }
        "ST_OVERLAPS" => {
            if da != db {
                if maria { int(false) } else { Value::Null }
            } else if maria {
                int(m.intersects() && !m.covered_by() && !mt.covered_by())
            } else {
                int(m.m[0][0] && m.m[0][2] && m.m[2][0] && m.ii_dim == da)
            }
        }
        _ => Value::Null,
    })
}

/// The bounding box of a geometry as a geometry: MariaDB always gives a
/// polygon; MySQL a point or line when the box has no area.
fn envelope(g: &Geom, maria: bool) -> Geom {
    let Some((x0, y0, x1, y1)) = g.bbox() else {
        return Geom::Collection(Vec::new());
    };
    if !maria {
        if x0 == x1 && y0 == y1 {
            return Geom::Point(Pt::new(x0, y0));
        }
        if x0 == x1 || y0 == y1 {
            return Geom::Line(vec![Pt::new(x0, y0), Pt::new(x1, y1)]);
        }
    }
    Geom::Polygon(vec![vec![
        Pt::new(x0, y0),
        Pt::new(x1, y0),
        Pt::new(x1, y1),
        Pt::new(x0, y1),
        Pt::new(x0, y0),
    ]])
}

/// The MBR predicates: the relation of the bounding boxes, as polygons
/// (MySQL; a degenerate box is a point or a line) or as closed
/// rectangles (MariaDB).
fn mbr(name: &str, ga: &model::Value, gb: &model::Value, maria: bool) -> Value {
    let (Some(a), Some(b)) = (ga.geom.bbox(), gb.geom.bbox()) else {
        return Value::Null;
    };
    if maria {
        // MariaDB (observed): `MBRContains` takes the boundary as inside;
        // `MBRTouches` is "the boxes meet and share an edge line" (never
        // for two points); the rest are the boxes' OGC relations, as
        // MySQL's.
        match name {
            "MBRCONTAINS" => {
                return int(b.0 >= a.0 && b.1 >= a.1 && b.2 <= a.2 && b.3 <= a.3);
            }
            "MBRTOUCHES" => {
                let meet = a.0 <= b.2 && b.0 <= a.2 && a.1 <= b.3 && b.1 <= a.3;
                let point = |p: (f64, f64, f64, f64)| p.0 == p.2 && p.1 == p.3;
                let edge = [a.0, a.2].iter().any(|x| *x == b.0 || *x == b.2)
                    || [a.1, a.3].iter().any(|y| *y == b.1 || *y == b.3);
                return int(meet && edge && !(point(a) && point(b)));
            }
            _ => {}
        }
    }
    let ea = envelope(&ga.geom, false);
    let eb = envelope(&gb.geom, false);
    let m = alg::relate(&ea, &eb);
    let mut mt = m;
    for i in 0..3 {
        for j in 0..3 {
            mt.m[i][j] = m.m[j][i];
        }
    }
    std::mem::swap(&mut mt.dim_a, &mut mt.dim_b);
    int(match name {
        "MBRCONTAINS" => mt.within(),
        "MBRWITHIN" => m.within(),
        "MBRINTERSECTS" => m.intersects(),
        "MBRDISJOINT" => !m.intersects(),
        "MBREQUALS" => m.equals(),
        "MBRTOUCHES" => m.touches(),
        // The boxes' interiors meet and each reaches past the other,
        // whatever their dimensions (observed: a square and a flat box).
        "MBROVERLAPS" => m.m[0][0] && m.m[0][2] && m.m[2][0],
        "MBRCOVERS" => mt.covered_by(),
        "MBRCOVEREDBY" => m.covered_by(),
        _ => false,
    })
}

fn wkb_of(g: &Geom) -> Value {
    let mut b = Vec::with_capacity(32);
    model::write_wkb(g, &mut b);
    Value::Bytes(Bytes::from(b))
}

fn text_value(s: String) -> Value {
    Value::Str(Bytes::from(s.into_bytes()))
}

/// The geometry as the user sees it: on MySQL a geographic system's
/// coordinates in its axis order (or the one an option asks for).
fn shown(g: &model::Value, maria: bool, axis: Option<bool>) -> Geom {
    match geographic(g.srid, maria) {
        Some(e) if axis.unwrap_or(e.lat_first) => swapped(g.geom.clone()),
        _ => g.geom.clone(),
    }
}

/// `ST_AsText` / `ST_AsBinary`, with MySQL's options argument.
fn as_output(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    arity(name, &nodes, 1, if maria { 1 } else { 2 })?;
    maria_check(name, &[&nodes[0]], env)?;
    let text = matches!(name, "ST_ASTEXT" | "ST_ASWKT");
    let ty = if text {
        text_type(env)
    } else {
        bytes_type(env)
    };
    let fname = msg_name(name, maria);
    let mut it = nodes.into_iter();
    let (Some(a), opt) = (it.next(), it.next()) else {
        return Err(SqlError::param_count(name));
    };
    Ok(Node::new(ty, name.to_ascii_lowercase(), move |ctx, row| {
        let v = a.eval(ctx, row)?;
        let Some(g) = read(&v, &fname, maria)? else {
            return Ok(Value::Null);
        };
        let axis = match &opt {
            Some(n) => {
                let o = n.eval(ctx, row)?;
                if o.is_null() {
                    return Ok(Value::Null);
                }
                axis_option(&o)
            }
            None => None,
        };
        let geom = shown(&g, maria, axis);
        Ok(if text {
            text_value(wkt::text(&geom, maria))
        } else {
            wkb_of(&geom)
        })
    }))
}

/// `ST_AsGeoJSON(g [, maxdec [, options]])`.
fn as_geojson(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    arity(name, &nodes, 1, 3)?;
    maria_check(name, &[&nodes[0]], env)?;
    let fname = msg_name(name, maria);
    let mut it = nodes.into_iter();
    let (Some(a), dec_n, opt_n) = (it.next(), it.next(), it.next()) else {
        return Err(SqlError::param_count(name));
    };
    Ok(Node::new(
        text_type(env),
        "st_asgeojson",
        move |ctx, row| {
            let v = a.eval(ctx, row)?;
            let Some(g) = read(&v, &fname, maria)? else {
                return Ok(Value::Null);
            };
            let dec = match &dec_n {
                Some(n) => {
                    let dv = n.eval(ctx, row)?;
                    match int_arg(ctx, &dv) {
                        Some(d) => u32::try_from(d.max(0)).ok(),
                        None => return Ok(Value::Null),
                    }
                }
                None => None,
            };
            let options = match &opt_n {
                Some(n) => {
                    let ov = n.eval(ctx, row)?;
                    match int_arg(ctx, &ov) {
                        Some(o) => u32::try_from(o.max(0)).unwrap_or(0),
                        None => return Ok(Value::Null),
                    }
                }
                None => 0,
            };
            Ok(text_value(geojson::write(
                &g.geom, g.srid, dec, options, maria,
            )))
        },
    ))
}

/// `ST_GeomFromGeoJSON(text [, options [, srid]])`.
fn from_geojson(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    arity(name, &nodes, 1, 3)?;
    let fname = msg_name(name, maria);
    let mut it = nodes.into_iter();
    let (Some(a), opt_n, srid_n) = (it.next(), it.next(), it.next()) else {
        return Err(SqlError::param_count(name));
    };
    Ok(Node::new(
        geometry_type(GeoType::Geometry),
        "st_geomfromgeojson",
        move |ctx, row| {
            let v = a.eval(ctx, row)?;
            let text = match &v {
                Value::Null => return Ok(Value::Null),
                Value::Bytes(b) | Value::Str(b) | Value::Json(b) => b.clone(),
                other => match crate::conv::to_text(other, &a.ty, maria) {
                    Some(t) => t,
                    None => return Ok(Value::Null),
                },
            };
            let options = match &opt_n {
                Some(n) => {
                    let ov = n.eval(ctx, row)?;
                    match int_arg(ctx, &ov) {
                        Some(o) => o,
                        None => return Ok(Value::Null),
                    }
                }
                None => 1,
            };
            let srid = match &srid_n {
                Some(n) => {
                    let sv = n.eval(ctx, row)?;
                    match srid_arg(ctx, &sv, &fname)? {
                        Some(s) => s,
                        None => return Ok(Value::Null),
                    }
                }
                None if maria => 0,
                None => 4326,
            };
            match geojson::read(&text, !maria && options == 1) {
                Ok(g) => {
                    if let Some(e) = geographic(srid, maria) {
                        check_range(&g, &e, &fname)?;
                    }
                    Ok(geo_value(srid, g))
                }
                Err(_) if maria => Ok(Value::Null),
                Err(geojson::Bad::Dimensions(n)) => Err(SqlError::new(
                    3073,
                    "HY000",
                    format!(
                        "Unsupported number of coordinate dimensions in function {fname}: Found {n}, expected 2"
                    ),
                )),
                Err(geojson::Bad::Invalid(why)) => Err(SqlError::new(
                    3070,
                    "HY000",
                    format!("Invalid GeoJSON data provided to function {fname}: {why}"),
                )),
            }
        },
    ))
}

/// `ST_SRID(g)`, and MySQL's `ST_SRID(g, srid)`.
fn srid_fn(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    arity(name, &nodes, 1, if maria { 1 } else { 2 })?;
    if nodes.len() == 1 {
        let ty = int_type(env, 10);
        return unary(name, nodes, env, ty, |_, g, _, _| {
            Ok(Value::Int(i64::from(g.srid)))
        });
    }
    let fname = msg_name(name, maria);
    let [a, s] = take(name, nodes)?;
    Ok(Node::new(
        geometry_type(GeoType::Geometry),
        "st_srid",
        move |ctx, row| {
            let v = a.eval(ctx, row)?;
            let sv = s.eval(ctx, row)?;
            let Some(mut g) = read(&v, &fname, maria)? else {
                return Ok(Value::Null);
            };
            let Some(srid) = srid_arg(ctx, &sv, &fname)? else {
                return Ok(Value::Null);
            };
            if let Some(e) = geographic(srid, maria) {
                check_range(&g.geom, &e, &fname)?;
            }
            g.srid = srid;
            Ok(out(&g))
        },
    ))
}

/// `ST_X` / `ST_Y` (and MySQL's setters), `ST_Latitude` / `ST_Longitude`.
fn coord(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    arity(name, &nodes, 1, if maria { 1 } else { 2 })?;
    maria_check(name, &[&nodes[0]], env)?;
    let fname = msg_name(name, maria);
    let setter = nodes.len() == 2;
    let mut ty = if setter {
        geometry_type(GeoType::Point)
    } else {
        double_type()
    };
    let name_s = name.to_owned();
    let mut it = nodes.into_iter();
    let (Some(a), val) = (it.next(), it.next()) else {
        return Err(SqlError::param_count(name));
    };
    // MySQL's coordinate of a value that can't be NULL can't be either (it
    // fails instead).
    if !maria && !setter {
        ty.nullable = a.ty.nullable;
    }
    Ok(Node::new(ty, name.to_ascii_lowercase(), move |ctx, row| {
        let v = a.eval(ctx, row)?;
        let Some(g) = read(&v, &fname, maria)? else {
            return Ok(Value::Null);
        };
        let Geom::Point(p) = g.geom else {
            if maria {
                return Ok(Value::Null);
            }
            return Err(unexpected("POINT", g.geom.ty(), &fname));
        };
        let geo = geographic(g.srid, maria);
        let lat_lon = matches!(name_s.as_str(), "ST_LATITUDE" | "ST_LONGITUDE");
        if lat_lon && geo.is_none() {
            return Err(SqlError::new(
                3726,
                "22S00",
                format!(
                    "Function {fname} is only defined for geographic spatial reference systems, but one of its arguments is in SRID {}, which is not geographic.",
                    g.srid
                ),
            ));
        }
        // Which stored coordinate the name reads: X is the first axis.
        let reads_y = match name_s.as_str() {
            "ST_LATITUDE" => true,
            "ST_LONGITUDE" => false,
            "ST_X" => geo.is_some_and(|e| e.lat_first),
            _ => !geo.is_some_and(|e| e.lat_first),
        };
        if let Some(n) = &val {
            let nv = n.eval(ctx, row)?;
            let Some(x) = crate::conv::to_f64(ctx, &nv) else {
                return Ok(Value::Null);
            };
            let q = if reads_y {
                Pt::new(p.x, x)
            } else {
                Pt::new(x, p.y)
            };
            let geom = Geom::Point(q);
            if let Some(e) = geo {
                check_range(&geom, &e, &fname)?;
            }
            return Ok(geo_value(g.srid, geom));
        }
        Ok(Value::Double(if reads_y { p.y } else { p.x }))
    }))
}

fn dimension(g: &Geom) -> Option<i64> {
    match g {
        Geom::Point(_) | Geom::MultiPoint(_) => Some(0),
        Geom::Line(_) | Geom::MultiLine(_) => Some(1),
        Geom::Polygon(_) | Geom::MultiPolygon(_) => Some(2),
        Geom::Collection(gs) => gs.iter().filter_map(dimension).max(),
    }
}

fn is_simple(g: &Geom, maria: bool) -> bool {
    match g {
        Geom::Point(_) | Geom::Polygon(_) | Geom::MultiPolygon(_) => true,
        Geom::Line(l) => alg::line_simple(l),
        Geom::MultiPoint(ps) => ps.iter().enumerate().all(|(i, p)| !ps[..i].contains(p)),
        Geom::MultiLine(ls) => {
            ls.iter().all(|l| alg::line_simple(l))
                && ls.iter().enumerate().all(|(i, l)| {
                    ls[..i].iter().all(|k| {
                        let m = alg::relate(&Geom::Line(l.clone()), &Geom::Line(k.clone()));
                        !m.m[0][0] && !m.m[0][1] && !m.m[1][0]
                    })
                })
        }
        Geom::Collection(gs) => {
            gs.iter().all(|x| is_simple(x, maria))
                && (!maria
                    || gs
                        .iter()
                        .enumerate()
                        .all(|(i, x)| gs[..i].iter().all(|y| !alg::relate(x, y).intersects())))
        }
    }
}

fn is_closed(g: &Geom) -> Option<bool> {
    match g {
        Geom::Line(l) => Some(l.first() == l.last()),
        Geom::MultiLine(ls) => Some(ls.iter().all(|l| l.first() == l.last())),
        _ => None,
    }
}

fn length(g: &Geom, maria: bool) -> Option<f64> {
    match g {
        Geom::Line(l) => Some(alg::line_length(l)),
        Geom::MultiLine(ls) => Some(ls.iter().map(|l| alg::line_length(l)).sum()),
        Geom::Point(_) | Geom::MultiPoint(_) if maria => Some(0.0),
        Geom::Collection(gs) if maria => {
            let mut s = 0.0;
            for x in gs {
                match x {
                    Geom::Polygon(_) | Geom::MultiPolygon(_) => {}
                    _ => s += length(x, true)?,
                }
            }
            Some(s)
        }
        _ => None,
    }
}

fn area(g: &Geom) -> f64 {
    match g {
        Geom::Polygon(p) => alg::poly_area(p),
        Geom::MultiPolygon(ps) => ps.iter().map(alg::poly_area).sum(),
        Geom::Collection(gs) => gs.iter().map(area).sum(),
        _ => 0.0,
    }
}

/// Builds a spatial function's node, if `name` is one: `None` when it
/// isn't (on this server).
pub(crate) fn build(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Option<Result<Node>> {
    let maria = env.maria();
    if !serves(name, maria) {
        return None;
    }
    let name = canonical(name, maria);
    if NOT_BUILT.contains(&name) {
        return Some(Err(SqlError::unsupported(&format!(
            "the spatial function {name}"
        ))));
    }
    Some(build_served(name, nodes, env))
}

#[allow(clippy::too_many_lines)] // one arm per function
fn build_served(name: &str, nodes: Vec<Node>, env: Env<'_>) -> Result<Node> {
    let maria = env.maria();
    match name {
        n if n.ends_with("FROMTEXT") || n.ends_with("FROMTXT") || n.ends_with("FROMWKB") => {
            from_input(n, nodes, env)
        }
        "POINT" => point(nodes, env),
        "LINESTRING" | "POLYGON" | "MULTIPOINT" | "MULTILINESTRING" | "MULTIPOLYGON"
        | "GEOMETRYCOLLECTION" | "GEOMCOLLECTION" => compose(name, nodes, env),
        "ST_ASTEXT" | "ST_ASWKT" | "ST_ASBINARY" | "ST_ASWKB" => as_output(name, nodes, env),
        "ST_SRID" => srid_fn(name, nodes, env),
        "ST_ASGEOJSON" => as_geojson(name, nodes, env),
        "ST_GEOMFROMGEOJSON" => from_geojson(name, nodes, env),
        "ST_X" | "ST_Y" | "ST_LATITUDE" | "ST_LONGITUDE" => coord(name, nodes, env),
        "ST_GEOMETRYTYPE" => unary(
            name,
            nodes,
            env,
            ExprType::string(
                if maria { 20 } else { 15 },
                env.conn(),
                Derivation::Coercible,
            )
            .nullable(),
            |_, g, _, maria| Ok(text_value(g.geom.ty().type_name(maria).to_owned())),
        ),
        "ST_DIMENSION" => unary(name, nodes, env, int_type(env, 10), |_, g, _, maria| {
            Ok(match dimension(&g.geom) {
                Some(d) => Value::Int(d),
                None if maria => Value::Int(0),
                None => Value::Null,
            })
        }),
        "ST_ISEMPTY" => unary(
            name,
            nodes,
            env,
            int_type(env, if env.maria() { 21 } else { 1 }),
            |_, g, _, maria| Ok(int(!maria && g.geom.is_empty())),
        ),
        "ST_ISSIMPLE" => {
            let [a] = take(name, nodes)?;
            maria_check(name, &[&a], env)?;
            let fname = msg_name(name, maria);
            Ok(Node::new(
                int_type(env, 1),
                "st_issimple",
                move |ctx, row| {
                    let v = a.eval(ctx, row)?;
                    Ok(match read(&v, &fname, maria)? {
                        Some(g) => int(is_simple(&g.geom, maria)),
                        None if maria => Value::Int(-1),
                        None => Value::Null,
                    })
                },
            ))
        }
        "ST_ISCLOSED" => {
            let [a] = take(name, nodes)?;
            maria_check(name, &[&a], env)?;
            let fname = msg_name(name, maria);
            Ok(Node::new(
                int_type(env, 1),
                "st_isclosed",
                move |ctx, row| {
                    let v = a.eval(ctx, row)?;
                    Ok(match read(&v, &fname, maria)?.map(|g| is_closed(&g.geom)) {
                        Some(Some(c)) => int(c),
                        _ if maria => Value::Int(-1),
                        _ => Value::Null,
                    })
                },
            ))
        }
        "ST_ISVALID" => unary(name, nodes, env, int_type(env, 1), |_, g, _, _| {
            Ok(int(valid(&g.geom)))
        }),
        "ST_ENVELOPE" => unary(
            name,
            nodes,
            env,
            geometry_type(GeoType::Geometry),
            |_, g, f, maria| {
                if geographic(g.srid, maria).is_some() {
                    return Err(geographic_refused(f, g.srid));
                }
                Ok(geo_value(g.srid, envelope(&g.geom, maria)))
            },
        ),
        "ST_CENTROID" => unary(
            name,
            nodes,
            env,
            geometry_type(GeoType::Point),
            |_, g, f, maria| {
                if geographic(g.srid, maria).is_some() {
                    return Err(geographic_refused(f, g.srid));
                }
                if maria && !matches!(g.geom, Geom::Polygon(_) | Geom::MultiPolygon(_)) {
                    return Ok(Value::Null);
                }
                Ok(match alg::centroid(&g.geom) {
                    Some(p) => geo_value(g.srid, Geom::Point(p)),
                    None if maria => Value::Null,
                    None if g.geom.is_empty() => Value::Null,
                    None => geo_value(g.srid, Geom::Collection(Vec::new())),
                })
            },
        ),
        "ST_NUMPOINTS" => unary(name, nodes, env, int_type(env, 10), |_, g, _, _| {
            Ok(match &g.geom {
                Geom::Line(l) => Value::Int(l.len() as i64),
                _ => Value::Null,
            })
        }),
        "ST_STARTPOINT" | "ST_ENDPOINT" => {
            let end = name == "ST_ENDPOINT";
            unary(
                name,
                nodes,
                env,
                geometry_type(GeoType::Point),
                move |_, g, _, _| {
                    Ok(match &g.geom {
                        Geom::Line(l) => {
                            let p = if end { l.last() } else { l.first() };
                            p.map_or(Value::Null, |p| geo_value(g.srid, Geom::Point(*p)))
                        }
                        _ => Value::Null,
                    })
                },
            )
        }
        "ST_EXTERIORRING" => unary(
            name,
            nodes,
            env,
            geometry_type(GeoType::LineString),
            |_, g, _, _| {
                Ok(match &g.geom {
                    Geom::Polygon(p) => p
                        .first()
                        .map_or(Value::Null, |r| geo_value(g.srid, Geom::Line(r.clone()))),
                    _ => Value::Null,
                })
            },
        ),
        "ST_NUMINTERIORRINGS" | "ST_NUMINTERIORRING" => {
            unary(name, nodes, env, int_type(env, 10), |_, g, _, _| {
                Ok(match &g.geom {
                    Geom::Polygon(p) => Value::Int(p.len().saturating_sub(1) as i64),
                    _ => Value::Null,
                })
            })
        }
        "ST_NUMGEOMETRIES" => unary(name, nodes, env, int_type(env, 10), |_, g, _, _| {
            Ok(match &g.geom {
                Geom::MultiPoint(v) => Value::Int(v.len() as i64),
                Geom::MultiLine(v) => Value::Int(v.len() as i64),
                Geom::MultiPolygon(v) => Value::Int(v.len() as i64),
                Geom::Collection(v) => Value::Int(v.len() as i64),
                _ => Value::Null,
            })
        }),
        "ST_POINTN" | "ST_INTERIORRINGN" | "ST_GEOMETRYN" => {
            let [a, n] = take(name, nodes)?;
            maria_check(name, &[&a], env)?;
            let fname = msg_name(name, maria);
            let which = name.to_owned();
            let sub = match name {
                "ST_POINTN" => GeoType::Point,
                "ST_INTERIORRINGN" => GeoType::LineString,
                _ => GeoType::Geometry,
            };
            Ok(Node::new(
                geometry_type(sub),
                name.to_ascii_lowercase(),
                move |ctx, row| {
                    let v = a.eval(ctx, row)?;
                    let nv = n.eval(ctx, row)?;
                    let Some(g) = read(&v, &fname, maria)? else {
                        return Ok(Value::Null);
                    };
                    let Some(i) = int_arg(ctx, &nv) else {
                        return Ok(Value::Null);
                    };
                    if i < 1 {
                        return Ok(Value::Null);
                    }
                    let i = (i - 1) as usize;
                    let part = match (which.as_str(), &g.geom) {
                        ("ST_POINTN", Geom::Line(l)) => l.get(i).map(|p| Geom::Point(*p)),
                        ("ST_INTERIORRINGN", Geom::Polygon(p)) => {
                            p.get(i + 1).map(|r| Geom::Line(r.clone()))
                        }
                        ("ST_GEOMETRYN", Geom::MultiPoint(v)) => v.get(i).map(|p| Geom::Point(*p)),
                        ("ST_GEOMETRYN", Geom::MultiLine(v)) => {
                            v.get(i).map(|l| Geom::Line(l.clone()))
                        }
                        ("ST_GEOMETRYN", Geom::MultiPolygon(v)) => {
                            v.get(i).map(|p| Geom::Polygon(p.clone()))
                        }
                        ("ST_GEOMETRYN", Geom::Collection(v)) => v.get(i).cloned(),
                        _ => None,
                    };
                    Ok(part.map_or(Value::Null, |p| geo_value(g.srid, p)))
                },
            ))
        }
        "ST_LENGTH" => {
            arity(name, &nodes, 1, 1)?;
            unary(name, nodes, env, double_type(), |_, g, _, maria| {
                if let Some(e) = geographic(g.srid, maria) {
                    return Ok(match &g.geom {
                        Geom::Line(l) => Value::Double(e.line_length(l)),
                        Geom::MultiLine(ls) => {
                            Value::Double(ls.iter().map(|l| e.line_length(l)).sum())
                        }
                        _ => Value::Null,
                    });
                }
                Ok(length(&g.geom, maria).map_or(Value::Null, Value::Double))
            })
        }
        "ST_AREA" => unary(name, nodes, env, double_type(), |_, g, f, maria| {
            if !maria && !matches!(g.geom, Geom::Polygon(_) | Geom::MultiPolygon(_)) {
                return Err(unexpected("POLYGON/MULTIPOLYGON", g.geom.ty(), f));
            }
            if geographic(g.srid, maria).is_some() {
                return Err(geographic_refused(f, g.srid));
            }
            Ok(Value::Double(area(&g.geom)))
        }),
        "ST_DISTANCE" => {
            arity(name, &nodes, 2, 2)?;
            binary(name, nodes, env, double_type(), |_, a, b, f, maria| {
                if let Some(e) = geographic(a.srid, maria) {
                    let pts = |g: &Geom| -> Option<Vec<Pt>> {
                        match g {
                            Geom::Point(p) => Some(vec![*p]),
                            Geom::MultiPoint(v) => Some(v.clone()),
                            _ => None,
                        }
                    };
                    let (Some(pa), Some(pb)) = (pts(&a.geom), pts(&b.geom)) else {
                        return Err(geographic_refused(f, a.srid));
                    };
                    let mut best = f64::INFINITY;
                    for p in &pa {
                        for q in &pb {
                            best = best.min(e.distance(*p, *q));
                        }
                    }
                    return Ok(if best.is_finite() {
                        Value::Double(best)
                    } else {
                        Value::Null
                    });
                }
                Ok(alg::distance(&a.geom, &b.geom).map_or(Value::Null, Value::Double))
            })
        }
        "ST_DISTANCE_SPHERE" => {
            arity(name, &nodes, 2, 3)?;
            let refs: Vec<&Node> = nodes.iter().take(2).collect();
            maria_check(name, &refs, env)?;
            let fname = msg_name(name, maria);
            let mut it = nodes.into_iter();
            let (Some(a), Some(b), r) = (it.next(), it.next(), it.next()) else {
                return Err(SqlError::param_count(name));
            };
            Ok(Node::new(
                double_type(),
                "st_distance_sphere",
                move |ctx, row| {
                    let va = a.eval(ctx, row)?;
                    let vb = b.eval(ctx, row)?;
                    let ga = read(&va, &fname, maria)?;
                    let gb = read(&vb, &fname, maria)?;
                    let radius = match &r {
                        Some(n) => {
                            let rv = n.eval(ctx, row)?;
                            match crate::conv::to_f64(ctx, &rv) {
                                Some(x) => Some(x),
                                None => return Ok(Value::Null),
                            }
                        }
                        None => None,
                    };
                    let (Some(ga), Some(gb)) = (ga, gb) else {
                        return Ok(Value::Null);
                    };
                    if !maria && ga.srid != gb.srid {
                        return Err(mixed_srids(&fname, ga.srid, gb.srid));
                    }
                    let geo = geographic(ga.srid, maria);
                    let radius = radius
                        .unwrap_or_else(|| geo.map_or(geodesy::SPHERE_RADIUS, |e| e.mean_radius()));
                    // Planar points are degrees of `π / 180` (observed: MySQL's and
                    // MariaDB's answers agree to the last digit with it).
                    let unit = geo.map_or(std::f64::consts::PI / 180.0, |e| e.unit);
                    let pts = |g: &Geom| -> Option<Vec<Pt>> {
                        match g {
                            Geom::Point(p) => Some(vec![*p]),
                            Geom::MultiPoint(v) => Some(v.clone()),
                            _ => None,
                        }
                    };
                    let (Some(pa), Some(pb)) = (pts(&ga.geom), pts(&gb.geom)) else {
                        if maria {
                            return Err(SqlError::new(
                                3034,
                                "HY000",
                                format!(
                                    "Calling geometry function {fname} with unsupported types of arguments."
                                ),
                            ));
                        }
                        return Err(SqlError::new(
                            3704,
                            "22S00",
                            format!(
                                "{fname}({}, {}) has not been implemented for {} spatial reference systems.",
                                ga.geom.ty().type_name(false),
                                gb.geom.ty().type_name(false),
                                if geo.is_some() {
                                    "geographic"
                                } else {
                                    "Cartesian"
                                }
                            ),
                        ));
                    };
                    let mut best = f64::INFINITY;
                    for p in &pa {
                        for q in &pb {
                            best = best.min(geodesy::haversine(*p, *q, radius, unit));
                        }
                    }
                    Ok(Value::Double(best))
                },
            ))
        }
        "ST_CONTAINS" | "ST_WITHIN" | "ST_INTERSECTS" | "ST_DISJOINT" | "ST_TOUCHES"
        | "ST_EQUALS" | "ST_CROSSES" | "ST_OVERLAPS" => {
            let which = name.to_owned();
            binary(
                name,
                nodes,
                env,
                int_type(env, 1),
                move |_, a, b, f, maria| relation(&which, a, b, f, maria),
            )
        }
        n if n.starts_with("MBR") => {
            let which = name.to_owned();
            binary(
                name,
                nodes,
                env,
                int_type(env, 1),
                move |_, a, b, f, maria| {
                    if geographic(a.srid, maria).is_some() {
                        return Err(geographic_refused(f, a.srid));
                    }
                    Ok(mbr(&which, a, b, maria))
                },
            )
        }
        _ => Err(SqlError::no_function(name)),
    }
}

/// `ST_IsValid` (MySQL): a geometry OGC calls valid.
fn valid(g: &Geom) -> bool {
    match g {
        Geom::Point(_) | Geom::MultiPoint(_) => true,
        Geom::Line(l) => l.len() >= 2 && l.windows(2).any(|w| w[0] != w[1]),
        Geom::MultiLine(ls) => ls.iter().all(|l| valid(&Geom::Line(l.clone()))),
        Geom::Polygon(p) => alg::poly_valid(p),
        Geom::MultiPolygon(ps) => {
            ps.iter().all(alg::poly_valid)
                && ps.iter().enumerate().all(|(i, p)| {
                    ps[..i].iter().all(|q| {
                        let m = alg::relate(&Geom::Polygon(p.clone()), &Geom::Polygon(q.clone()));
                        !m.m[0][0]
                    })
                })
        }
        Geom::Collection(gs) => gs.iter().all(valid),
    }
}

/// The text of a stored geometry value as WKT (for messages and the
/// gateway's checks): `None` if the bytes hold none.
#[must_use]
pub fn stored_wkt(b: &[u8], maria: bool) -> Option<String> {
    let v = model::read_stored(b).ok()?;
    Some(wkt::text(&v.geom, maria))
}

/// The type and SRID of a stored geometry value, if the bytes hold one.
#[must_use]
pub fn stored_type(b: &[u8]) -> Option<(GeoType, u32)> {
    let v = model::read_stored(b).ok()?;
    v.geom.finite().then(|| (v.geom.ty(), v.srid))
}

/// Whether MySQL knows the SRID (0, or one of its systems).
#[must_use]
pub fn known_srid(srid: u64) -> bool {
    srs(srid).is_some()
}

/// What MySQL calls a geographic system of `srid`.
#[must_use]
pub fn srid_is_geographic(srid: u32) -> bool {
    geographic(srid, false).is_some()
}
