---
redirect_from:
    - /docs/sql/functions/search/geo
title: Geo Functions
sidebar_label: Geo Functions
description: "Find shapes that intersect or contain a region, or lie within a distance of a point: ST_Intersects, ST_Contains and ST_Distance_Between, also on GeoJSON."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

## Geospatial Functions {#geospatial-functions}

These functions answer the common spatial questions: which shapes overlap a region, which region encloses a point, what falls within a distance band of a location. A [geospatial index](../../../../search/geospatial-search.md) of the column answers them without reading the other rows, and they return the same without an index.

The column holds [`GEOMETRY`](../../types/geometry.md), [`GEOGRAPHY`](../../types/geography.md) or `JSON` with [GeoJSON](https://geojson.org/). The other argument is a value of these types, or text with WKT or GeoJSON. In GeoJSON and WKT alike, coordinates are written **`[longitude, latitude]`** (x then y), not lat/lon.

| Function | Description |
| :--- | :--- |
| [`ST_Intersects(field, shape)`](#st_intersects) | True where the shape in the column shares any space with `shape`. Commutative. |
| [`ST_Contains(a, b)`](#st_contains) | True where `a` fully contains `b`. Direction-dependent — argument order matters. |
| [`ST_Distance_Between(field, centroid, min, max [, incl_min [, incl_max]])`](#st_distance_between) | True where the geodesic distance to `centroid` falls in `[min, max]`. |
| [`ST_Distance_Centroid(field, centroid)`](#st_distance_centroid) | Geodesic distance (metres) from the centroid of the shape to `centroid`. |

[Geospatial Search](../../../../search/geospatial-search.md#spatial-predicates) lists every function and operator the index answers; [Geometry Functions](../geometry.md#testing-relationships) describes them.

:::note Shapes in `JSON`
`ST_Intersects`, `ST_Contains`, `ST_Covers`, `ST_CoveredBy`, `ST_DWithin`, `ST_Distance`, `ST_Distance_Between` and `ST_Distance_Centroid` take `JSON`, and answer as they do for a `GEOGRAPHY`: on the globe and in metres. The value is read as a GeoJSON geometry; when an index answers the function, the [dictionary](./tokenizers/encode-geojson.md) of the index says how it is read. A value that is not a shape gives `NULL`. `sdb_shape_of_text(text)` reads GeoJSON in the same way and returns the `GEOGRAPHY`; it is also how `EXPLAIN` shows the column in these functions. To convert GeoJSON to a `GEOMETRY`, with an error for a value that is not a shape, use [`ST_GeomFromGeoJSON`](../geometry.md#st_geomfromgeojson-function).
:::

#### `ST_Intersects(field, shape)` {#st_intersects}

True for rows whose shape shares **any** space with `shape` — touching an edge or a single point counts. This is the workhorse predicate: a bounding box, a neighbourhood polygon or a single point all flow through the same call.

| Parameter | Type | Description |
| :--- | :--- | :--- |
| `field` | `GEOMETRY` / `GEOGRAPHY` / `JSON` | The column of shapes. |
| `shape` | the same types, or WKT or GeoJSON text | The query shape to test for overlap. |

<SqlLogicTest id="sql/functions/full_text_search/st_intersects" />

The query `shape` may equally be supplied as **GeoJSON** instead of WKT — every geo function accepts either form (GeoJSON coordinates are `[longitude, latitude]`):

<SqlLogicTest id="sql/functions/full_text_search/st_intersects_geojson" />

**How it works.** `ST_Intersects` is **commutative**: `ST_Intersects(field, shape)` and `ST_Intersects(shape, field)` return the same rows, so argument order is free. Intersection includes shared boundaries — a point lying exactly on a polygon's edge intersects it. It is the complement of disjointness, so "find everything *not* near this region" is `NOT ST_Intersects(...)`.

**Behavior matrix.** Against a fixed query polygon — the square `[0,0]–[10,10]` — over a small set of shapes:

| Row | Shape | Intersects `[0,0]–[10,10]`? | Why |
| :--- | :--- | :---: | :--- |
| `red_square` | polygon `[0,0]–[10,10]` | ✅ | identical to the query — fully overlaps |
| `inner_point` | point `(5,5)` | ✅ | sits inside the square |
| `edge_point` | point `(10,5)` | ✅ | lies on the right edge — boundary counts |
| `overlap_box` | polygon `[5,5]–[15,15]` | ✅ | overlaps the upper-right quadrant |
| `far_point` | point `(50,50)` | ❌ | well outside the square |

<SqlLogicTest id="sql/functions/full_text_search/st_intersects_matrix" />

#### `ST_Contains(a, b)` {#st_contains}

True where `a` fully contains `b` — no part of `b` lies outside `a`. Unlike `ST_Intersects`, `ST_Contains` is **directional**: the order of arguments decides the question being asked.

In a `JSON` column the boundary of `a` belongs to it, as for `ST_Covers`. For a `GEOMETRY` at least one point of `b` has to lie in the interior of `a`: a polygon does not contain a point on its edge, but `ST_Covers` is true for the two. A `GEOGRAPHY` has only `ST_Covers` and `ST_CoveredBy`.

| Parameter | Type | Description |
| :--- | :--- | :--- |
| `a` | `GEOMETRY` / `JSON`, or WKT or GeoJSON text | The containing ("outer") shape. |
| `b` | `GEOMETRY` / `JSON`, or WKT or GeoJSON text | The contained ("inner") shape. |

<SqlLogicTest id="sql/functions/full_text_search/st_contains" />

**How it works — argument order matters.** Put the `field`, a `JSON` column here, in whichever slot frames your question:

- **`ST_Contains(query_shape, field)`** — *which shapes fall inside the query region?* The query shape is the outer boundary; matches are the rows contained within it. Over the same `[0,0]–[10,10]` square:

  <SqlLogicTest id="sql/functions/full_text_search/st_contains_query_field" />

  | Row | Shape | Inside `[0,0]–[10,10]`? | Why |
  | :--- | :--- | :---: | :--- |
  | `red_square` | polygon `[0,0]–[10,10]` | ✅ | equal shapes — contained (boundary included) |
  | `inner_point` | point `(5,5)` | ✅ | strictly inside |
  | `edge_point` | point `(10,5)` | ✅ | on the boundary — still contained |
  | `overlap_box` | polygon `[5,5]–[15,15]` | ❌ | spills outside the square |
  | `far_point` | point `(50,50)` | ❌ | outside |

- **`ST_Contains(field, query_shape)`** — *which shapes enclose this location?* The field is the outer shape; a point query finds the polygon(s) covering it. Over the same data with the query point `(5,5)`:

  <SqlLogicTest id="sql/functions/full_text_search/st_contains_field_query" />

  | Row | Shape | Contains point `(5,5)`? | Why |
  | :--- | :--- | :---: | :--- |
  | `red_square` | polygon `[0,0]–[10,10]` | ✅ | the point is inside it |
  | `inner_point` | point `(5,5)` | ✅ | a geometry contains itself |
  | `overlap_box` | polygon `[5,5]–[15,15]` | ✅ | `(5,5)` is its corner — on the boundary |
  | `edge_point`, `far_point` | points | ❌ | a point can only contain itself |

Swapping the arguments flips the result set, so always frame the containing shape first.

#### `ST_Distance_Between(field, centroid, min, max [, incl_min [, incl_max]])` {#st_distance_between}

True for rows whose **geodesic** distance to `centroid` falls inside the `[min, max]` band — a distance ring around a point.

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `field` | `GEOGRAPHY` / `JSON`, or `GEOMETRY` with longitudes and latitudes | — | The column of shapes. Distances are measured from the centroid of each. |
| `centroid` | the same types, or WKT or GeoJSON text | — | The point distances are measured from, or a shape, for its centroid. |
| `min` | `DOUBLE` (metres) | — | Lower bound of the distance band. |
| `max` | `DOUBLE` (metres) | — | Upper bound of the distance band. |
| `incl_min` | `BOOLEAN` | `true` | Whether `min` itself matches. |
| `incl_max` | `BOOLEAN` | `true` | Whether `max` itself matches. |

<SqlLogicTest id="sql/functions/full_text_search/st_distance_between" />

**How it works.** Distance is **geodesic** — measured over a sphere of the Earth's mean radius in **metres**, not in coordinate degrees — so a 3 km band means 3 km on the ground regardless of latitude. Setting `min = 0` gives a plain radius query; a non-zero `min` excludes a hole in the middle, which is how you express "between 300 m and 3 km away". Around the Kremlin (`POINT(37.617499 55.752023)`) over four points, the band `[300, 3000]` keeps only the mid-ring location:

<SqlLogicTest id="sql/functions/full_text_search/st_distance_between_ring" />

| Row | Approx. distance | In band `[300, 3000]`? | Why |
| :--- | :--- | :---: | :--- |
| `kremlin` | ~0 m | ❌ | below `min` (it is the centre) |
| `red_square` | ~280 m | ❌ | below `min` (300 m) |
| `gorky_park` | ~2.5 km | ✅ | inside the band |
| `spb_palace` | ~630 km | ❌ | far above `max` |

#### `ST_Distance_Centroid(field, centroid)` {#st_distance_centroid}

Geodesic distance, in metres, from the centroid of a shape to `centroid`. An index answers its comparison with a constant — a radius query reads as `ST_Distance_Centroid(...) < radius`. The distance between the nearest points of two shapes is `ST_Distance`.

| Parameter | Type | Description |
| :--- | :--- | :--- |
| `field` | `GEOGRAPHY` / `JSON`, or `GEOMETRY` with longitudes and latitudes | The column of shapes. |
| `centroid` | the same types, or WKT or GeoJSON text | The point distances are measured from, or a shape, for its centroid. |

<SqlLogicTest id="sql/functions/full_text_search/st_distance_centroid" />

**How it works.** A bare `< radius` comparison is a circle around `centroid`. Around the Kremlin, a 3 km radius keeps the three nearby points and drops the one ~630 km away:

<SqlLogicTest id="sql/functions/full_text_search/st_distance_centroid_ring" />

`ST_Distance_Centroid(field, c) < r` is the open-disc form of `ST_Distance_Between(field, c, 0, r, true, false)`.

#### `a <-> b` {#distance-operator}

As in PostGIS, `<->` between two `GEOMETRY` values is their planar distance in coordinate units — the same value as `ST_Distance(a, b)` — and between two `GEOGRAPHY` values their distance on a sphere in metres. It works in any expression, `ORDER BY` included, and an index answers its comparison with a constant and finds the [nearest rows](../../../../search/geospatial-search.md#nearest-rows) for `ORDER BY a <-> b LIMIT k`. It doesn't take `JSON` operands.

:::caution `<->` of a `GEOMETRY` is planar, not geodesic
For longitudes and latitudes in a `GEOMETRY`, `<->` returns **degrees**, not metres. Cast one side to [`GEOGRAPHY`](../../types/geography.md) for metres, as in the last column of the example. An index of the `GEOMETRY` column answers both.
:::

<SqlLogicTest id="sql/functions/full_text_search/geometry_distance_operator" />

## Coming from Elasticsearch

[Elasticsearch / OpenSearch geo queries](https://www.elastic.co/guide/en/elasticsearch/reference/current/geo-queries.html) map onto SereneDB's `ST_*` predicates as follows (the left column links to the Elasticsearch reference):

| Elasticsearch / OpenSearch | SereneDB |
| :--- | :--- |
| [`geo_shape`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-shape-query.html) `INTERSECTS` (default relation) | `ST_Intersects` |
| [`geo_shape`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-shape-query.html) `WITHIN` | `ST_Contains(query_shape, field)`, `ST_CoveredBy(field, query_shape)` |
| [`geo_shape`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-shape-query.html) `CONTAINS` | `ST_Contains(field, query_shape)`, `ST_Covers(field, query_shape)` |
| [`geo_distance`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-distance-query.html) | `ST_DWithin`, `ST_Distance_Centroid(...) < r`, `ST_Distance_Between` |
| [`geo_distance`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-distance-query.html) ring (two clauses) | `ST_Distance_Between` (single call, inclusive flags) |
| [`geo_bounding_box`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-bounding-box-query.html) | `ST_Intersects` with a rectangular `Polygon` |
| [`geo_polygon`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-polygon-query.html) | `ST_Intersects` / `ST_Contains` with a `Polygon` |

**Notable differences.** SereneDB folds bounding-box and polygon queries into the same `ST_Intersects` / `ST_Contains` predicates rather than offering them as distinct query types, and expresses a distance ring in a single `ST_Distance_Between` call. The `DISJOINT` relation of `geo_shape` is `ST_Disjoint` for a `GEOMETRY` and `NOT ST_Intersects(...)` for every column.

## See also

- [Full-Text Search Functions](./full-text.md) — operators, constructors, parsers
- [Inverted Index](../../../../search/index.md) · [Geospatial Search](../../../../search/geospatial-search.md)
- [`GEOMETRY`](../../types/geometry.md) and [`GEOGRAPHY`](../../types/geography.md) data types · [CREATE TEXT SEARCH DICTIONARY](../../statements/create-text-search-dictionary/index.md)
