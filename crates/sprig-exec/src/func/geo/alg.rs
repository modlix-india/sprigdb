//! Planar geometry: lengths, areas, distances, centroids and the spatial
//! relations, on the Cartesian plane (SRID 0 and projected systems).
//!
//! The relations come from one comparison of two geometries
//! ([`relate`]): each one's points and segments, split where they meet
//! the other's, are located in the other (interior, boundary, exterior),
//! which fills a DE-9IM matrix of "is this intersection empty" answers
//! and the dimension of the interiors' intersection. The predicates read
//! the matrix: MySQL's are OGC's; MariaDB's `ST_Contains`, `ST_Within`,
//! `ST_Crosses` and `ST_Overlaps` count the boundary as inside (its
//! answers, observed: a polygon contains a point on its edge).

use super::model::{Geom, Line, Poly, Pt};

/// Where a point lies with respect to a geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Loc {
    Interior,
    Boundary,
    Exterior,
}

impl Loc {
    fn at(self) -> usize {
        match self {
            Loc::Interior => 0,
            Loc::Boundary => 1,
            Loc::Exterior => 2,
        }
    }
}

fn cross(o: Pt, a: Pt, b: Pt) -> f64 {
    (a.x - o.x) * (b.y - o.y) - (a.y - o.y) * (b.x - o.x)
}

fn between(v: f64, a: f64, b: f64) -> bool {
    v >= a.min(b) && v <= a.max(b)
}

/// `p` lies on the closed segment `a`–`b`.
fn on_segment(p: Pt, a: Pt, b: Pt) -> bool {
    if p == a || p == b {
        return true;
    }
    let c = cross(a, b, p);
    let scale = (b.x - a.x).abs().max((b.y - a.y).abs()).max(1e-300);
    c.abs() <= 1e-12 * scale * scale.max(1.0) && between(p.x, a.x, b.x) && between(p.y, a.y, b.y)
}

/// The points where segments `a`–`b` and `c`–`d` meet: none, one, or the
/// two ends of a shared stretch.
fn seg_meet(a: Pt, b: Pt, c: Pt, d: Pt, out: &mut Vec<Pt>) {
    let d1 = cross(c, d, a);
    let d2 = cross(c, d, b);
    let d3 = cross(a, b, c);
    let d4 = cross(a, b, d);
    if ((d1 > 0.0 && d2 < 0.0) || (d1 < 0.0 && d2 > 0.0))
        && ((d3 > 0.0 && d4 < 0.0) || (d3 < 0.0 && d4 > 0.0))
    {
        let t = d1 / (d1 - d2);
        out.push(Pt::new(a.x + t * (b.x - a.x), a.y + t * (b.y - a.y)));
        return;
    }
    for (p, s, e) in [(a, c, d), (b, c, d), (c, a, b), (d, a, b)] {
        if on_segment(p, s, e) && !out.contains(&p) {
            out.push(p);
        }
    }
}

/// The distance from `p` to the segment `a`–`b`.
pub(crate) fn point_seg(p: Pt, a: Pt, b: Pt) -> f64 {
    let (dx, dy) = (b.x - a.x, b.y - a.y);
    let len2 = dx * dx + dy * dy;
    if len2 == 0.0 {
        return dist(p, a);
    }
    let t = ((p.x - a.x) * dx + (p.y - a.y) * dy) / len2;
    if t <= 0.0 {
        dist(p, a)
    } else if t >= 1.0 {
        dist(p, b)
    } else {
        let q = Pt::new(a.x + t * dx, a.y + t * dy);
        dist(p, q)
    }
}

/// The distance between two points.
pub(crate) fn dist(a: Pt, b: Pt) -> f64 {
    let (dx, dy) = (a.x - b.x, a.y - b.y);
    (dx * dx + dy * dy).sqrt()
}

fn seg_seg(a: Pt, b: Pt, c: Pt, d: Pt) -> f64 {
    let mut m = Vec::new();
    seg_meet(a, b, c, d, &mut m);
    if !m.is_empty() {
        return 0.0;
    }
    point_seg(a, c, d)
        .min(point_seg(b, c, d))
        .min(point_seg(c, a, b))
        .min(point_seg(d, a, b))
}

/// Where `p` lies in a ring's area: inside, on an edge, or outside.
fn in_ring(p: Pt, r: &[Pt]) -> Loc {
    let mut inside = false;
    for w in r.windows(2) {
        let (a, b) = (w[0], w[1]);
        if on_segment(p, a, b) {
            return Loc::Boundary;
        }
        if (a.y > p.y) != (b.y > p.y) {
            let x = a.x + (p.y - a.y) * (b.x - a.x) / (b.y - a.y);
            if p.x < x {
                inside = !inside;
            }
        }
    }
    if inside { Loc::Interior } else { Loc::Exterior }
}

fn in_poly(p: Pt, poly: &[Line]) -> Loc {
    let Some(outer) = poly.first() else {
        return Loc::Exterior;
    };
    match in_ring(p, outer) {
        Loc::Interior => {}
        other => return other,
    }
    for hole in &poly[1..] {
        match in_ring(p, hole) {
            Loc::Interior => return Loc::Exterior,
            Loc::Boundary => return Loc::Boundary,
            Loc::Exterior => {}
        }
    }
    Loc::Interior
}

/// The boundary points of line strings by the mod-2 rule: the ends that
/// end an odd number of them.
fn line_boundary(lines: &[&[Pt]]) -> Vec<Pt> {
    let mut ends: Vec<(Pt, usize)> = Vec::new();
    for l in lines {
        if l.len() < 2 || l.first() == l.last() {
            continue;
        }
        for p in [l[0], l[l.len() - 1]] {
            match ends.iter_mut().find(|(q, _)| *q == p) {
                Some((_, n)) => *n += 1,
                None => ends.push((p, 1)),
            }
        }
    }
    ends.into_iter()
        .filter(|(_, n)| n % 2 == 1)
        .map(|(p, _)| p)
        .collect()
}

/// A geometry taken apart: points, line strings and polygons, with the
/// line strings' boundary.
struct Parts<'a> {
    points: Vec<Pt>,
    lines: Vec<&'a [Pt]>,
    polys: Vec<&'a Poly>,
    line_ends: Vec<Pt>,
}

impl<'a> Parts<'a> {
    fn of(g: &'a Geom) -> Self {
        let mut p = Parts {
            points: Vec::new(),
            lines: Vec::new(),
            polys: Vec::new(),
            line_ends: Vec::new(),
        };
        p.add(g);
        p.line_ends = line_boundary(&p.lines);
        p
    }

    fn add(&mut self, g: &'a Geom) {
        match g {
            Geom::Point(q) => self.points.push(*q),
            Geom::MultiPoint(qs) => self.points.extend_from_slice(qs),
            Geom::Line(l) => self.lines.push(l),
            Geom::MultiLine(ls) => self.lines.extend(ls.iter().map(Vec::as_slice)),
            Geom::Polygon(p) => self.polys.push(p),
            Geom::MultiPolygon(ps) => self.polys.extend(ps.iter()),
            Geom::Collection(gs) => gs.iter().for_each(|g| self.add(g)),
        }
    }

    fn dim(&self) -> i32 {
        if !self.polys.is_empty() {
            2
        } else if !self.lines.is_empty() {
            1
        } else if !self.points.is_empty() {
            0
        } else {
            -1
        }
    }

    /// Where `p` lies: the highest-dimension part decides the interior.
    fn locate(&self, p: Pt) -> Loc {
        let mut boundary = false;
        for poly in &self.polys {
            match in_poly(p, poly) {
                Loc::Interior => return Loc::Interior,
                Loc::Boundary => boundary = true,
                Loc::Exterior => {}
            }
        }
        if boundary {
            return Loc::Boundary;
        }
        let mut on_line = false;
        for l in &self.lines {
            if l.len() == 1 && l[0] == p {
                on_line = true;
            }
            if l.windows(2).any(|w| on_segment(p, w[0], w[1])) {
                on_line = true;
            }
        }
        if on_line {
            return if self.line_ends.contains(&p) {
                Loc::Boundary
            } else {
                Loc::Interior
            };
        }
        if self.points.contains(&p) {
            return Loc::Interior;
        }
        Loc::Exterior
    }

    /// Every segment, with where it lies in its own geometry: line string
    /// segments are interior, ring edges boundary.
    fn segments(&self) -> Vec<(Pt, Pt, Loc)> {
        let mut v = Vec::new();
        for l in &self.lines {
            for w in l.windows(2) {
                v.push((w[0], w[1], Loc::Interior));
            }
        }
        for poly in &self.polys {
            for r in poly.iter() {
                for w in r.windows(2) {
                    v.push((w[0], w[1], Loc::Boundary));
                }
            }
        }
        v
    }

    /// Every vertex, with where it lies in its own geometry.
    fn vertices(&self) -> Vec<(Pt, Loc)> {
        let mut v: Vec<(Pt, Loc)> = self.points.iter().map(|p| (*p, Loc::Interior)).collect();
        for l in &self.lines {
            for p in l.iter() {
                let own = if self.line_ends.contains(p) {
                    Loc::Boundary
                } else {
                    Loc::Interior
                };
                v.push((*p, own));
            }
        }
        for poly in &self.polys {
            for p in poly.iter().flatten() {
                v.push((*p, Loc::Boundary));
            }
        }
        // A point of a collection may lie inside its own polygon or line.
        for (p, own) in &mut v {
            *own = self.locate(*p).min_with(*own);
        }
        v
    }

    /// A point inside each polygon, away from its rings.
    fn inner_points(&self) -> Vec<Pt> {
        self.polys.iter().filter_map(|p| inner_point(p)).collect()
    }
}

impl Loc {
    /// The deeper of two locations (interior over boundary over exterior).
    fn min_with(self, o: Loc) -> Loc {
        if self.at() <= o.at() { self } else { o }
    }
}

/// A point strictly inside a polygon: the middle of the widest stretch
/// of a horizontal line through the polygon's middle that lies inside.
fn inner_point(poly: &Poly) -> Option<Pt> {
    let outer = poly.first()?;
    let (mut lo, mut hi) = (f64::INFINITY, f64::NEG_INFINITY);
    for p in outer {
        lo = lo.min(p.y);
        hi = hi.max(p.y);
    }
    for k in [0.5, 0.25, 0.75, 0.125, 0.375, 0.625, 0.875] {
        let y = lo + (hi - lo) * k;
        let mut xs = Vec::new();
        for r in poly {
            for w in r.windows(2) {
                let (a, b) = (w[0], w[1]);
                if (a.y > y) != (b.y > y) {
                    xs.push(a.x + (y - a.y) * (b.x - a.x) / (b.y - a.y));
                }
            }
        }
        xs.sort_by(f64::total_cmp);
        let mut best: Option<(f64, f64)> = None;
        for pair in xs.chunks(2) {
            if let [a, b] = pair
                && best.is_none_or(|(c, d)| b - a > d - c)
            {
                best = Some((*a, *b));
            }
        }
        if let Some((a, b)) = best
            && b > a
        {
            let p = Pt::new(f64::midpoint(a, b), y);
            if in_poly(p, poly) == Loc::Interior {
                return Some(p);
            }
        }
    }
    None
}

/// The DE-9IM answers of two geometries: `m[i][j]` says whether
/// `A`'s part `i` meets `B`'s part `j` (interior, boundary, exterior),
/// and `ii_dim` the dimension of the interiors' meeting (-1: none).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Matrix {
    pub(crate) m: [[bool; 3]; 3],
    pub(crate) ii_dim: i32,
    pub(crate) dim_a: i32,
    pub(crate) dim_b: i32,
}

impl Matrix {
    fn set(&mut self, a: Loc, b: Loc) {
        self.m[a.at()][b.at()] = true;
    }

    fn transposed(self) -> Matrix {
        let mut m = [[false; 3]; 3];
        for (i, row) in m.iter_mut().enumerate() {
            for (j, x) in row.iter_mut().enumerate() {
                *x = self.m[j][i];
            }
        }
        Matrix {
            m,
            ii_dim: self.ii_dim,
            dim_a: self.dim_b,
            dim_b: self.dim_a,
        }
    }

    pub(crate) fn intersects(&self) -> bool {
        self.m[0][0] || self.m[0][1] || self.m[1][0] || self.m[1][1]
    }

    /// `A` within `B` (OGC).
    pub(crate) fn within(&self) -> bool {
        self.m[0][0] && !self.m[0][2] && !self.m[1][2]
    }

    /// No part of `A` outside `B`, and they meet (`B` covers `A`).
    pub(crate) fn covered_by(&self) -> bool {
        self.intersects() && !self.m[0][2] && !self.m[1][2]
    }

    pub(crate) fn equals(&self) -> bool {
        self.m[0][0] && !self.m[0][2] && !self.m[1][2] && !self.m[2][0] && !self.m[2][1]
    }

    pub(crate) fn touches(&self) -> bool {
        self.intersects() && !self.m[0][0]
    }
}

/// Splits segment `a`–`b` at the points in `cuts` that lie on it, in
/// order.
fn split(a: Pt, b: Pt, cuts: &[Pt]) -> Vec<Pt> {
    let mut on: Vec<(f64, Pt)> = cuts
        .iter()
        .filter(|c| **c != a && **c != b && on_segment(**c, a, b))
        .map(|c| {
            let t = if (b.x - a.x).abs() >= (b.y - a.y).abs() {
                (c.x - a.x) / (b.x - a.x)
            } else {
                (c.y - a.y) / (b.y - a.y)
            };
            (t, *c)
        })
        .collect();
    on.sort_by(|x, y| x.0.total_cmp(&y.0));
    let mut v = Vec::with_capacity(on.len() + 2);
    v.push(a);
    v.extend(on.into_iter().map(|(_, p)| p));
    v.push(b);
    v
}

/// Locates every piece of `x` in `y` and records it in `mx` (rows: `x`).
fn sweep(x: &Parts<'_>, y: &Parts<'_>, mx: &mut Matrix) {
    let ys = y.segments();
    for (p, own) in x.vertices() {
        let at = y.locate(p);
        mx.set(own, at);
        if own == Loc::Interior && at == Loc::Interior {
            mx.ii_dim = mx.ii_dim.max(0);
        }
    }
    for (a, b, own) in x.segments() {
        let mut cuts = Vec::new();
        for (c, d, _) in &ys {
            seg_meet(a, b, *c, *d, &mut cuts);
        }
        for (p, q) in split(a, b, &cuts)
            .windows(2)
            .map(|w| (w[0], w[1]))
            .filter(|(p, q)| p != q)
        {
            let mid = Pt::new(f64::midpoint(p.x, q.x), f64::midpoint(p.y, q.y));
            let at = y.locate(mid);
            mx.set(own, at);
            if own == Loc::Interior && at == Loc::Interior {
                mx.ii_dim = mx.ii_dim.max(1);
            }
        }
        // A meeting point lies where it lies in its own geometry: the end
        // of a line string is its boundary even on an interior segment.
        for c in &cuts {
            let at = y.locate(*c);
            let own_c = x.locate(*c);
            mx.set(own_c, at);
            if own_c == Loc::Interior && at == Loc::Interior {
                mx.ii_dim = mx.ii_dim.max(0);
            }
        }
    }
}

/// Compares `a` with `b`.
pub(crate) fn relate(a: &Geom, b: &Geom) -> Matrix {
    let pa = Parts::of(a);
    let pb = Parts::of(b);
    let mut m = Matrix {
        m: [[false; 3]; 3],
        ii_dim: -1,
        dim_a: pa.dim(),
        dim_b: pb.dim(),
    };
    m.m[2][2] = true;
    sweep(&pa, &pb, &mut m);
    let mut t = m.transposed();
    sweep(&pb, &pa, &mut t);
    let mut m = t.transposed();
    // Areas: what the boundaries can't tell.
    let area_a = !pa.polys.is_empty();
    let area_b = !pb.polys.is_empty();
    for (x, y, rows) in [(&pa, &pb, false), (&pb, &pa, true)] {
        if x.polys.is_empty() {
            continue;
        }
        let other_area = !y.polys.is_empty();
        let mut seen = [false; 3];
        for p in x.inner_points() {
            seen[y.locate(p).at()] = true;
        }
        for (i, s) in seen.iter().enumerate() {
            if *s {
                let at = [Loc::Interior, Loc::Boundary, Loc::Exterior][i];
                if rows {
                    m.set(at, Loc::Interior);
                } else {
                    m.set(Loc::Interior, at);
                }
                if i == 0 && other_area {
                    m.ii_dim = 2;
                }
            }
        }
        // An area's interior always reaches past a lower-dimension
        // geometry.
        if !other_area {
            if rows {
                m.set(Loc::Exterior, Loc::Interior);
            } else {
                m.set(Loc::Interior, Loc::Exterior);
            }
        }
    }
    if area_a && area_b {
        // A boundary inside the other's interior: that interior meets
        // both sides of it.
        let b_in_a = m.m[0][1];
        let a_in_b = m.m[1][0];
        if b_in_a {
            m.set(Loc::Interior, Loc::Interior);
            m.set(Loc::Interior, Loc::Exterior);
            m.ii_dim = 2;
        }
        if a_in_b {
            m.set(Loc::Interior, Loc::Interior);
            m.set(Loc::Exterior, Loc::Interior);
            m.ii_dim = 2;
        }
        // A boundary outside the other: the interior next to it is too.
        if m.m[1][2] {
            m.set(Loc::Interior, Loc::Exterior);
        }
        if m.m[2][1] {
            m.set(Loc::Exterior, Loc::Interior);
        }
        if m.m[0][0] {
            m.ii_dim = 2;
        }
    }
    m
}

// ---- measures -----------------------------------------------------------

/// The length of a line string.
pub(crate) fn line_length(l: &[Pt]) -> f64 {
    l.windows(2).map(|w| dist(w[0], w[1])).sum()
}

/// A ring's signed area (counter-clockwise positive).
fn ring_area(r: &[Pt]) -> f64 {
    // The trapezoid form both servers sum (their last digits agree with
    // it, not with the cross-product form): positive when clockwise.
    let mut s = 0.0;
    for w in r.windows(2) {
        s += (w[0].x + w[1].x) * (w[0].y - w[1].y);
    }
    -s / 2.0
}

/// A polygon's area: its exterior's, less its holes'.
pub(crate) fn poly_area(p: &Poly) -> f64 {
    let mut it = p.iter();
    let Some(outer) = it.next() else {
        return 0.0;
    };
    let mut a = ring_area(outer).abs();
    for h in it {
        a -= ring_area(h).abs();
    }
    a
}

/// The shortest distance between two geometries (0 when they meet);
/// `None` when either is empty.
pub(crate) fn distance(a: &Geom, b: &Geom) -> Option<f64> {
    if a.is_empty() || b.is_empty() {
        return None;
    }
    if relate(a, b).intersects() {
        return Some(0.0);
    }
    let pa = Parts::of(a);
    let pb = Parts::of(b);
    let sa = pa.segments();
    let sb = pb.segments();
    let va: Vec<Pt> = pa.vertices().into_iter().map(|v| v.0).collect();
    let vb: Vec<Pt> = pb.vertices().into_iter().map(|v| v.0).collect();
    let mut best = f64::INFINITY;
    for p in &va {
        for q in &vb {
            best = best.min(dist(*p, *q));
        }
        for (c, d, _) in &sb {
            best = best.min(point_seg(*p, *c, *d));
        }
    }
    for q in &vb {
        for (c, d, _) in &sa {
            best = best.min(point_seg(*q, *c, *d));
        }
    }
    for (a1, b1, _) in &sa {
        for (c, d, _) in &sb {
            best = best.min(seg_seg(*a1, *b1, *c, *d));
        }
    }
    best.is_finite().then_some(best)
}

/// The centroid of the highest-dimension parts, OGC's rule: areas weigh by
/// area, lines by length, points equally.
pub(crate) fn centroid(g: &Geom) -> Option<Pt> {
    let p = Parts::of(g);
    if !p.polys.is_empty() {
        // Relative to the first vertex (MySQL's last digits agree with this
        // form; MariaDB's sometimes differ by one unit, SE1855).
        let o = p.polys[0].first().and_then(|r| r.first()).copied()?;
        let (mut sx, mut sy, mut sa) = (0.0, 0.0, 0.0);
        for poly in &p.polys {
            for (i, r) in poly.iter().enumerate() {
                let (mut a, mut cx, mut cy) = (0.0, 0.0, 0.0);
                for w in r.windows(2) {
                    let (x1, y1) = (w[0].x - o.x, w[0].y - o.y);
                    let (x2, y2) = (w[1].x - o.x, w[1].y - o.y);
                    let f = x1 * y2 - x2 * y1;
                    a += f;
                    cx += (x1 + x2) * f;
                    cy += (y1 + y2) * f;
                }
                // Holes count against the area whatever their direction.
                let sign = if (i == 0) == (a >= 0.0) { 1.0 } else { -1.0 };
                sx += sign * cx;
                sy += sign * cy;
                sa += sign * a;
            }
        }
        if sa == 0.0 {
            return None;
        }
        return Some(Pt::new(sx / (3.0 * sa) + o.x, sy / (3.0 * sa) + o.y));
    }
    if !p.lines.is_empty() {
        let (mut sx, mut sy, mut sl) = (0.0, 0.0, 0.0);
        for l in &p.lines {
            for w in l.windows(2) {
                let d = dist(w[0], w[1]);
                sx += d * (w[0].x + w[1].x) / 2.0;
                sy += d * (w[0].y + w[1].y) / 2.0;
                sl += d;
            }
        }
        if sl == 0.0 {
            return None;
        }
        return Some(Pt::new(sx / sl, sy / sl));
    }
    if p.points.is_empty() {
        return None;
    }
    let n = p.points.len() as f64;
    let sx: f64 = p.points.iter().map(|q| q.x).sum();
    let sy: f64 = p.points.iter().map(|q| q.y).sum();
    Some(Pt::new(sx / n, sy / n))
}

/// Whether a polygon's rings are simple and its holes inside it, without
/// crossings: `ST_IsValid` of a polygon.
pub(crate) fn poly_valid(p: &Poly) -> bool {
    for r in p {
        if r.len() < 4 || r.first() != r.last() || ring_area(r) == 0.0 {
            return false;
        }
        if !ring_simple(r) {
            return false;
        }
    }
    for (i, r) in p.iter().enumerate() {
        for (j, s) in p.iter().enumerate() {
            if i >= j {
                continue;
            }
            for w in r.windows(2) {
                for v in s.windows(2) {
                    let mut m = Vec::new();
                    seg_meet(w[0], w[1], v[0], v[1], &mut m);
                    if m.len() > 1 {
                        return false;
                    }
                    if let Some(x) = m.first()
                        && *x != w[0]
                        && *x != w[1]
                        && *x != v[0]
                        && *x != v[1]
                    {
                        return false;
                    }
                }
            }
        }
    }
    // Holes inside the exterior.
    p.iter()
        .skip(1)
        .all(|h| h.iter().all(|q| in_ring(*q, &p[0]) != Loc::Exterior))
}

/// A ring with no edge meeting another except its neighbours at their
/// shared vertex.
fn ring_simple(r: &[Pt]) -> bool {
    let n = r.len() - 1;
    for i in 0..n {
        for j in i + 1..n {
            let adjacent = j == i + 1 || (i == 0 && j == n - 1);
            let mut m = Vec::new();
            seg_meet(r[i], r[i + 1], r[j], r[j + 1], &mut m);
            if adjacent {
                if m.len() > 1 {
                    return false;
                }
            } else if !m.is_empty() {
                return false;
            }
        }
    }
    true
}

/// Whether a line string doesn't cross or touch itself (except a closed
/// one at its ends).
pub(crate) fn line_simple(l: &[Pt]) -> bool {
    let n = l.len();
    if n < 3 {
        return true;
    }
    let closed = l.first() == l.last();
    for i in 0..n - 1 {
        for j in i + 1..n - 1 {
            let mut m = Vec::new();
            seg_meet(l[i], l[i + 1], l[j], l[j + 1], &mut m);
            if j == i + 1 {
                if m.len() > 1 {
                    return false;
                }
                continue;
            }
            if closed && i == 0 && j == n - 2 {
                if m.len() > 1 || m.first().is_some_and(|p| *p != l[0]) {
                    return false;
                }
                continue;
            }
            if !m.is_empty() {
                return false;
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::super::wkt::{Rules, parse};
    use super::*;

    fn g(s: &str) -> Geom {
        parse(s.as_bytes(), Rules { maria: false }).unwrap()
    }

    #[test]
    fn relations_as_mysql_answers() {
        // From mysql:8.4 (5 Dec 2026): contains, within, intersects,
        // touches, equals.
        let square = g("POLYGON((0 0,4 0,4 4,0 4,0 0))");
        let cases = [
            ("POINT(2 2)", true, true, false),
            ("POINT(4 2)", false, true, true),
            ("POINT(5 5)", false, false, false),
            ("LINESTRING(1 1,3 3)", true, true, false),
            ("LINESTRING(1 1,5 1)", false, true, false),
            ("LINESTRING(0 0,4 0)", false, true, true),
            ("POLYGON((1 1,3 1,3 3,1 3,1 1))", true, true, false),
            ("POLYGON((4 0,8 0,8 4,4 4,4 0))", false, true, true),
            ("POLYGON((2 2,6 2,6 6,2 6,2 2))", false, true, false),
        ];
        for (b, contains, intersects, touches) in cases {
            let m = relate(&square, &g(b));
            assert_eq!(m.transposed().within(), contains, "contains {b}");
            assert_eq!(m.intersects(), intersects, "intersects {b}");
            assert_eq!(m.touches(), touches, "touches {b}");
        }
        assert!(relate(&square, &square).equals());
        let holed = g("POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,6 3,6 6,3 6,3 3))");
        assert!(!relate(&holed, &g("POINT(5 5)")).intersects());
        assert_eq!(distance(&holed, &g("POINT(5 5)")), Some(1.0));
        assert!(
            !relate(&holed, &g("POLYGON((2 2,6 2,6 6,2 6,2 2))"))
                .transposed()
                .within()
        );
    }

    #[test]
    fn measures() {
        assert_eq!(
            poly_area(
                &match g("POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2))") {
                    Geom::Polygon(p) => p,
                    _ => unreachable!(),
                }
            ),
            96.0
        );
        let c = centroid(&g("LINESTRING(0 0,3 4,3 0)")).unwrap();
        assert!((c.x - 2.166_666_666_666_666_5).abs() < 1e-12 && (c.y - 2.0).abs() < 1e-12);
        assert_eq!(
            distance(&g("POINT(2 2)"), &g("POLYGON((4 0,8 0,8 4,4 4,4 0))")),
            Some(2.0)
        );
    }
}
