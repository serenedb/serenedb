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

The column holds [`GEOMETRY`](../../types/geometry.md) or [`GEOGRAPHY`](../../types/geography.md). The other argument is a value of these types, or text with WKT or [GeoJSON](https://geojson.org/). In GeoJSON and WKT alike, coordinates are written **`[longitude, latitude]`** (x then y), not lat/lon.

| Function | Description |
| :--- | :--- |
| [`ST_Intersects(field, shape)`](#st_intersects) | True where the shape in the column shares any space with `shape`. Commutative. |
| [`ST_Contains(a, b)`, `ST_Covers(a, b)`](#st_contains) | True where `a` fully contains `b`. Direction-dependent — argument order matters. |
| [`ST_Distance_Between(field, centroid, min, max [, incl_min [, incl_max]])`](#st_distance_between) | True where the geodesic distance to `centroid` falls in `[min, max]`. |
| [`ST_Distance_Centroid(field, centroid)`](#st_distance_centroid) | Geodesic distance (metres) from the centroid of the shape to `centroid`. |

[Geospatial Search](../../../../search/geospatial-search.md#spatial-predicates) lists every function and operator the index answers; [Geometry Functions](../geometry.md#testing-relationships) describes them.

:::note Shapes in `JSON`, text and bytes
A value of type `JSON`, `TEXT` or `BYTEA` is read as the type of the other argument: on the globe and in metres next to a `GEOGRAPHY`, on the plane next to a `GEOMETRY`. Two texts are read as `GEOMETRY` by a function that takes both types. `JSON` or `BYTEA` without a shape beside it fails with `Could not choose a best candidate function`: say which type it holds with a cast, `doc::GEOGRAPHY` or `doc::GEOMETRY`. A value that is not a shape is an error, and `TRY_CAST(doc AS GEOGRAPHY)` gives `NULL` for it. [`ST_GeomFromGeoJSON`](../geometry.md#st_geomfromgeojson-function) converts GeoJSON to a `GEOMETRY` too.
:::

#### `ST_Intersects(field, shape)` {#st_intersects}

True for rows whose shape shares **any** space with `shape` — touching an edge or a single point counts. This is the workhorse predicate: a bounding box, a neighbourhood polygon or a single point all flow through the same call.

| Parameter | Type | Description |
| :--- | :--- | :--- |
| `field` | `GEOMETRY` / `GEOGRAPHY` | The column of shapes. |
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

#### `ST_Contains(a, b)` and `ST_Covers(a, b)` {#st_contains}

True where `a` fully contains `b` — no part of `b` lies outside `a`. Unlike `ST_Intersects`, these are **directional**: the order of arguments decides the question being asked.

The two differ on the boundary. For `ST_Contains` at least one point of `b` has to lie in the interior of `a`: a polygon does not contain a point on its edge, but `ST_Covers` is true for the two. `ST_Contains` takes `GEOMETRY`. A `GEOGRAPHY` has only `ST_Covers` and `ST_CoveredBy`, which is `ST_Covers` with the arguments swapped.

| Parameter | Type | Description |
| :--- | :--- | :--- |
| `a` | `GEOMETRY`, for `ST_Covers` also `GEOGRAPHY`, or WKT or GeoJSON text | The containing ("outer") shape. |
| `b` | the same types, or WKT or GeoJSON text | The contained ("inner") shape. |

<SqlLogicTest id="sql/functions/full_text_search/st_contains" />

**How it works — argument order matters.** Put the `field` in whichever slot frames your question:

- **`ST_Contains(query_shape, field)`** — *which shapes fall inside the query region?* The query shape is the outer boundary; matches are the rows contained within it. Over the same `[0,0]–[10,10]` square:

  <SqlLogicTest id="sql/functions/full_text_search/st_contains_query_field" />

- **`ST_Contains(field, query_shape)`** — *which shapes enclose this location?* The field is the outer shape; a point query finds the polygon(s) containing it. Over the same data with the query point `(5,5)`:

  <SqlLogicTest id="sql/functions/full_text_search/st_contains_field_query" />

The two functions side by side, for the square and for the point:

<SqlLogicTest id="sql/functions/full_text_search/st_covers_matrix" />

| Row | Shape | The square `[0,0]–[10,10]` contains it? | It contains the point `(5,5)`? |
| :--- | :--- | :--- | :--- |
| `red_square` | polygon `[0,0]–[10,10]` | ✅ equal shapes | ✅ the point is inside it |
| `inner_point` | point `(5,5)` | ✅ strictly inside | ✅ a shape contains itself |
| `edge_point` | point `(10,5)` | only `ST_Covers`: it is on the boundary | ❌ a point can only contain itself |
| `overlap_box` | polygon `[5,5]–[15,15]` | ❌ spills outside the square | only `ST_Covers`: `(5,5)` is its corner |
| `far_point` | point `(50,50)` | ❌ outside | ❌ |

Swapping the arguments flips the result set, so always frame the containing shape first.

#### `ST_Distance_Between(field, centroid, min, max [, incl_min [, incl_max]])` {#st_distance_between}

True for rows whose **geodesic** distance to `centroid` falls inside the `[min, max]` band — a distance ring around a point.

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `field` | `GEOGRAPHY`, or `GEOMETRY` with longitudes and latitudes | — | The column of shapes. Distances are measured from the centroid of each. |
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
| `field` | `GEOGRAPHY`, or `GEOMETRY` with longitudes and latitudes | The column of shapes. |
| `centroid` | the same types, or WKT or GeoJSON text | The point distances are measured from, or a shape, for its centroid. |

<SqlLogicTest id="sql/functions/full_text_search/st_distance_centroid" />

**How it works.** A bare `< radius` comparison is a circle around `centroid`. Around the Kremlin, a 3 km radius keeps the three nearby points and drops the one ~630 km away:

<SqlLogicTest id="sql/functions/full_text_search/st_distance_centroid_ring" />

`ST_Distance_Centroid(field, c) < r` is the open-disc form of `ST_Distance_Between(field, c, 0, r, true, false)`.

#### `a <-> b` {#distance-operator}

As in PostGIS, `<->` between two `GEOMETRY` values is their planar distance in coordinate units — the same value as `ST_Distance(a, b)` — and between two `GEOGRAPHY` values their distance on a sphere in metres. It works in any expression, `ORDER BY` included, and an index answers its comparison with a constant and finds the [nearest rows](../../../../search/geospatial-search.md#nearest-rows) for `ORDER BY a <-> b LIMIT k`.

:::caution `<->` of a `GEOMETRY` is planar, not geodesic
For longitudes and latitudes in a `GEOMETRY`, `<->` returns **degrees**, not metres. Cast one side to [`GEOGRAPHY`](../../types/geography.md) for metres, as in the last column of the example. An index of the `GEOMETRY` column answers both.
:::

<SqlLogicTest id="sql/functions/full_text_search/geometry_distance_operator" />

## Coming from Elasticsearch

[Elasticsearch / OpenSearch geo queries](https://www.elastic.co/guide/en/elasticsearch/reference/current/geo-queries.html) map onto SereneDB's `ST_*` predicates as follows (the left column links to the Elasticsearch reference):

| Elasticsearch / OpenSearch | SereneDB |
| :--- | :--- |
| [`geo_shape`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-shape-query.html) `INTERSECTS` (default relation) | `ST_Intersects` |
| [`geo_shape`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-shape-query.html) `WITHIN` | `ST_Covers(query_shape, field)`, `ST_CoveredBy(field, query_shape)` |
| [`geo_shape`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-shape-query.html) `CONTAINS` | `ST_Covers(field, query_shape)` |
| [`geo_distance`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-distance-query.html) | `ST_DWithin`, `ST_Distance_Centroid(...) < r`, `ST_Distance_Between` |
| [`geo_distance`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-distance-query.html) ring (two clauses) | `ST_Distance_Between` (single call, inclusive flags) |
| [`geo_bounding_box`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-bounding-box-query.html) | `ST_Intersects` with a rectangular `Polygon` |
| [`geo_polygon`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-geo-polygon-query.html) | `ST_Intersects` / `ST_Covers` with a `Polygon` |

**Notable differences.** SereneDB folds bounding-box and polygon queries into the same `ST_Intersects` / `ST_Covers` predicates rather than offering them as distinct query types, and expresses a distance ring in a single `ST_Distance_Between` call. The `DISJOINT` relation of `geo_shape` is `ST_Disjoint` for a `GEOMETRY` and `NOT ST_Intersects(...)` for every column.

## See also

- [Full-Text Search Functions](./full-text.md) — operators, constructors, parsers
- [Inverted Index](../../../../search/index.md) · [Geospatial Search](../../../../search/geospatial-search.md)
- [`GEOMETRY`](../../types/geometry.md) and [`GEOGRAPHY`](../../types/geography.md) data types · [CREATE TEXT SEARCH DICTIONARY](../../statements/create-text-search-dictionary/index.md)
