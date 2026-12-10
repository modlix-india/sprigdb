---
title: Geospatial
audience: [user, dba]
sidebar:
  order: 7
---

# Geospatial

This page covers storing locations and shapes and querying them by distance and area.

On SprigDB's storage engine, SQL spatial columns (`GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON` and the multi and collection types) and the common `ST_` functions work on both SQL ports, each with its own server's answers (below). `SPATIAL INDEX` isn't available yet (39960), so spatial filters scan the table. Redis's GEO commands work, with Redis's own distances. MongoDB's geospatial indexes and queries, and locations on key-value API keys, aren't available yet.

## Where geospatial works

| Protocol | Today |
|---|---|
| Redis | `GEOADD`, `GEOSEARCH`, `GEODIST` and the rest, on sorted sets scored by a 52-bit geohash, with Redis's sphere of radius 6,372,797.560856 m |
| SQL, MySQL persona (port 3306) | Spatial columns in MySQL's stored form and the common `ST_` functions, with MySQL 8.4's answers (WGS 84 ellipsoid for SRID 4326); no `SPATIAL INDEX` yet (39960) |
| SQL, MariaDB persona (port 3307) | Spatial columns in MariaDB's stored form and the common `ST_` functions, planar, as MariaDB 11.8; no `SPATIAL INDEX` yet (39960) |
| MongoDB | `2dsphere` and `2d` indexes and the `$geoNear` stage fail with 39662 |
| Key-value API | Key locations and `GeoSearch` fail with 39960 |

## Redis

The Redis geo commands work as in Redis 7.2: a geo key is a sorted set whose scores are 52-bit geohashes, and distances use Redis's haversine formula and earth radius, so results match Redis exactly.

| Command | Options |
|---|---|
| `GEOADD` | `NX`, `XX`, `CH` |
| `GEOPOS`, `GEODIST`, `GEOHASH` | Redis's units: `m`, `km`, `mi`, `ft` |
| `GEOSEARCH` | `FROMMEMBER`, `FROMLONLAT`, `BYRADIUS`, `BYBOX`, `ASC`, `DESC`, `COUNT` (with `ANY`), `WITHCOORD`, `WITHDIST`, `WITHHASH` |
| `GEOSEARCHSTORE` | as `GEOSEARCH`, plus `STOREDIST` |
| `GEORADIUS`, `GEORADIUSBYMEMBER` and their `_RO` forms | Redis's, including `STORE` and `STOREDIST` |

```text
GEOADD stores 72.8 18.9 mumbai 73.85 18.52 pune 77.2 28.6 delhi
GEOSEARCH stores FROMLONLAT 73 19 BYRADIUS 200 km ASC WITHDIST
```

Redis's coordinate limits apply: longitude −180 to 180, latitude −85.05112878 to 85.05112878. Because a geo key is a sorted set, every other sorted-set command works on it, and SQL sees its members in the `db<n>__zset` table with the geohash as the score. See [Key-value](key-value.md).

A search reads every member of the key and keeps those inside the shape, so its cost grows with the size of the key. Split very large geo sets by region into several keys.

## SQL: MySQL persona

MySQL 8.4 reads SRID 4326 (WGS 84) coordinates latitude first and measures them on the ellipsoid; MariaDB treats every geometry as planar. Each SQL port answers as its own server: on 3306, SprigDB reads and writes a geographic system's coordinates in its axis order (latitude first for 4326; `'axis-order=long-lat'` turns it), keeps longitude in X, as MySQL does, so the stored bytes are the same as MySQL's, and measures distances in metres on the ellipsoid.

- **Types.** `GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON` and `GEOMCOLLECTION` (`GEOMETRYCOLLECTION`), with the `SRID n` attribute. A column stores only a geometry of its type and SRID: 1416 for anything else, 3643 for another SRID, even with `INSERT IGNORE`.
- **Functions.** The text and WKB constructors (`ST_GeomFromText`, `ST_PointFromText`, ..., `ST_GeomFromWKB`, ...), `POINT()`, `LINESTRING()`, `POLYGON()` and the multi and collection constructors, `ST_AsText`, `ST_AsBinary`, `ST_SRID`, `ST_X`, `ST_Y`, `ST_Latitude`, `ST_Longitude`, `ST_GeometryType`, `ST_Dimension`, `ST_IsEmpty`, `ST_IsSimple`, `ST_IsClosed`, `ST_IsValid`, `ST_Envelope`, `ST_Centroid`, `ST_NumPoints`, `ST_PointN`, `ST_StartPoint`, `ST_EndPoint`, `ST_ExteriorRing`, `ST_NumInteriorRings`, `ST_InteriorRingN`, `ST_NumGeometries`, `ST_GeometryN`, `ST_Length`, `ST_Area`, `ST_Distance`, `ST_Distance_Sphere`, `ST_AsGeoJSON`, `ST_GeomFromGeoJSON`, `ST_Contains`, `ST_Within`, `ST_Intersects`, `ST_Disjoint`, `ST_Touches`, `ST_Equals`, `ST_Crosses`, `ST_Overlaps` and the `MBR` functions.
- **Errors as MySQL.** Text or bytes that are no geometry (3037), a geometry of the wrong type (3516), an unknown SRID (3548, from MySQL's own list of reference systems), two SRIDs in one call (3033), a latitude or longitude out of range (3617, 3616).
- **On the ellipsoid.** `ST_Distance` between points and `ST_Length` use Boost's Andoyer formula, as MySQL, so the numbers agree to the last digit; `ST_Distance_Sphere` uses the ellipsoid's mean radius.

```sql test
CREATE TABLE stores (
  id INT PRIMARY KEY,
  city VARCHAR(20),
  loc POINT NOT NULL SRID 4326
);
INSERT INTO stores VALUES
  (1, 'mumbai', ST_GeomFromText('POINT(18.9 72.8)', 4326)),
  (2, 'delhi',  ST_GeomFromText('POINT(28.6 77.2)', 4326)),
  (3, 'pune',   ST_PointFromText('POINT(18.52 73.85)', 4326)),
  (4, 'kolkata', ST_GeomFromText('POINT(88.36 22.57)', 4326, 'axis-order=long-lat'));
```

Kolkata was written longitude first, with `'axis-order=long-lat'`, and reads back latitude first:

```sql test
SELECT city, ST_Latitude(loc) AS latitude, ST_Longitude(loc) AS longitude, ST_AsText(loc) AS wkt
FROM stores WHERE id = 4;
```

```text output
city	latitude	longitude	wkt
kolkata	22.57	88.36	POINT(22.57 88.36)
```

The distance between two stores, in metres on the ellipsoid:

```sql test
SELECT a.city AS from_city, b.city AS to_city, ST_Distance(a.loc, b.loc) AS metres
FROM stores a JOIN stores b ON a.id < b.id
WHERE a.id = 1 AND b.id = 3;
```

```text output
from_city	to_city	metres
mumbai	pune	118464.62200381035
```

A distance filter or a nearest-neighbour query works and gives MySQL's answer, but reads every row of the table: there is no spatial index to narrow it yet.

```sql test
SELECT city FROM stores
WHERE ST_Distance(loc, ST_GeomFromText('POINT(18.9 72.8)', 4326)) < 150000
ORDER BY id;
```

```text output
city
mumbai
pune
```

### Limits on the MySQL persona

- `SPATIAL INDEX` (and a plain key on a geometry column, which MySQL makes spatial) is refused with 39960 after MySQL's own checks (1252 for a nullable column, 1687, 3728).
- On a geographic system (SRID 4326 and the other `GEOGCS` systems), `ST_Area`, `ST_Envelope`, `ST_Centroid`, the `MBR` functions, and relations and distances involving a line or polygon answer 39960: they need geodesic edges.
- `ST_Buffer`, `ST_Union`, `ST_Intersection`, `ST_Difference`, `ST_SymDifference`, `ST_ConvexHull`, `ST_Simplify`, `ST_Transform` and the geohash functions answer 39960.

## SQL: MariaDB persona

The MariaDB persona (port 3307) answers as MariaDB 11.8: planar everywhere, coordinates as written, SRIDs kept but not checked. Text that isn't a geometry gives `NULL` instead of an error, WKT is read leniently (`LINESTRING(0 0)` is a line), and an argument that is neither a geometry nor a binary string fails with 4079 when the statement is prepared. `ST_Contains` and `ST_Within` count a point on the boundary as inside, as MariaDB does. The old names without `ST_` (`AsText`, `GeomFromText`, `GLength`, `X`, ...) work. `SPATIAL INDEX`, and a key on a geometry column, are refused with 39960. See [MySQL and MariaDB](../connect/mysql-and-mariadb.md).

## Errors

| Code | Name | When |
|---|---|---|
| 39662 | (MongoDB) | A MongoDB geo feature that isn't offered |
| 39960 | `ER_SPRIG_NOT_ON_ENGINE` | A key location or `GeoSearch` on the key-value API |

The SQL ports otherwise return MySQL's or MariaDB's own errors. See [Error codes](../reference/errors.md).

## What's not supported

- `SPATIAL INDEX` on SQL tables; geodesic areas, relations and distances of lines and polygons on the MySQL persona (39960, above).
- MongoDB's `2dsphere` and `2d` indexes, and its geo query operators and stages.
- Locations on key-value API keys, and location filters on vector searches.
- Redis geo searches that read only the covering geohash ranges: every member of the key is read.
- Geo in full-text search: the `geo` field type and the `geoShape`, `geoWithin` and `near` operators of `$search` fail with 39823 `ER_SPRIG_SEARCH_UNSUPPORTED`. See [Search](search.md).

## Related

- [Key-value](key-value.md)
- [Documents](documents.md)
- [Vectors](vectors.md)
- [MySQL compatibility](../sql/overview.md)
