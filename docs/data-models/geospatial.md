---
title: Geospatial
audience: [user, dba]
sidebar:
  order: 7
---

# Geospatial

This page covers storing locations and shapes and querying them by distance and area.

On SprigDB's storage engine, Redis's GEO commands work, with Redis's own distances. SQL spatial types and functions, MongoDB's geospatial indexes and queries, and locations on key-value API keys aren't available yet.

## Where geospatial works

| Protocol | Today |
|---|---|
| Redis | `GEOADD`, `GEOSEARCH`, `GEODIST` and the rest, on sorted sets scored by a 52-bit geohash, with Redis's sphere of radius 6,372,797.560856 m |
| SQL (ports 3306 and 3307) | A table can declare geometry columns (`POINT`, `GEOMETRY`, ...), but the spatial functions (`ST_*`) and `SPATIAL INDEX` aren't available yet |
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

## Errors

| Code | Name | When |
|---|---|---|
| 39662 | (MongoDB) | A MongoDB geo feature that isn't offered |
| 39960 | `ER_SPRIG_NOT_ON_ENGINE` | A key location or `GeoSearch` on the key-value API |

See [Error codes](../reference/errors.md).

## What's not supported

- SQL spatial functions (`ST_*`) and `SPATIAL INDEX`.
- MongoDB's `2dsphere` and `2d` indexes, and its geo query operators and stages.
- Locations on key-value API keys, and location filters on vector searches.
- Redis geo searches that read only the covering geohash ranges: every member of the key is read.
- Geo in full-text search: the `geo` field type and the `geoShape`, `geoWithin` and `near` operators of `$search` fail with 39823 `ER_SPRIG_SEARCH_UNSUPPORTED`. See [Search](search.md).

## Related

- [Key-value](key-value.md)
- [Documents](documents.md)
- [Vectors](vectors.md)
