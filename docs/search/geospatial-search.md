---
redirect_from:
    - /docs/sql/indexes/inverted/geospatial-search
    - /docs/cookbook/search/geospatial-search
title: Geospatial Search
description: "Index GeoJSON or GEOMETRY columns with an inverted index. Find rows with ST_Intersects or ST_Contains, within a radius, and count points for a heatmap."
sidebar_position: 10
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

# Geospatial Search

"Near me" is a search too. The [inverted index](./index.md) indexes geographic shapes for fast spatial predicates — finding which points fall inside a region, which regions contain a location and so on. It keeps geometry next to text, so a distance filter runs on the same index that answers your keyword queries and you can mix the two in one `WHERE`. Geometries can be stored either as [GeoJSON](https://geojson.org/) in a `JSON` column or as values of the native `GEOMETRY` type, and both are indexed with a geospatial text search dictionary.

## Creating a geospatial index

Use the `encode_geojson` dictionary template on a `JSON` column holding GeoJSON. The column type must be `JSON` or `GEOMETRY` — a plain `VARCHAR` is rejected for geo analyzers:

<SqlLogicTest id="search/geospatial-search/example_001" />

The `encode_geojson` template indexes `Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString` and `MultiPolygon` geometries. A row holding a `GeometryCollection`, a value that is not valid GeoJSON, or a shape with a line whose points are all the same or a ring with fewer than three different points, is stored without an error but gets no geo terms, so the spatial predicates below never find it. GeoJSON coordinates are `[longitude, latitude]`. Geo search is two-dimensional: it ignores an altitude after them, and the Z and M coordinates of a `GEOMETRY`. The outer ring of a GeoJSON polygon runs counterclockwise, and a clockwise ring encloses the rest of the globe. The direction of a `GEOMETRY` ring has no such meaning if the ring spans less than 180° of longitude. Search a wider one as several narrower polygons with `OR`: as one polygon it finds other rows with the index than without it. An `encode_geopoint` template is also available for extracting a point from latitude/longitude fields of a JSON object, and the `encode_geojson` template accepts `coding := 's2point'` to store a compact [S2](http://s2geometry.io/) encoding of each geometry instead of the source value.

### Indexing a `GEOMETRY` column

The native [`GEOMETRY`](../reference/sql/types/geometry.md) type is indexed the same way, with two requirements. The column must be declared with the CRS84 coordinate reference system, as `GEOMETRY('OGC:CRS84')`: without one, or with another, `CREATE INDEX` fails. And it takes only the `encode_geojson` template, with the default `source` coding or with `coding := 's2point'`; `encode_geopoint` reads JSON fields and needs a `JSON` column. Values are written from WKT, which uses the same `longitude latitude` axis order as GeoJSON:

<SqlLogicTest id="search/geospatial-search/example_005" />

Query shapes may be supplied as GeoJSON text (as above) **or** as `GEOMETRY` literals. For example, `ST_Distance_Centroid` accepts a `GEOMETRY` centroid:

<SqlLogicTest id="search/geospatial-search/example_006" />

### Indexing latitude/longitude with `encode_geopoint`

When your data already stores coordinates as separate latitude and longitude fields of a JSON object, the `encode_geopoint` template builds a point from them directly — no GeoJSON assembly needed. Name the two fields with the `latitude` and `longitude` options:

<SqlLogicTest id="search/geospatial-search/example_007" />

## Spatial predicates

### `ST_Intersects`

`ST_Intersects(field, shape)` matches rows whose indexed geometry shares any space with the query `shape` — the bounding-box query in [Creating a geospatial index](#creating-a-geospatial-index) finds every point and polygon intersecting that region. Intersection with a `Point` matches the polygons that cover it:

<SqlLogicTest id="search/geospatial-search/example_002" />

`ST_Intersects` is commutative — the field and shape arguments may be swapped.

### `ST_Contains`

`ST_Contains` is directional, so argument order matters:

- `ST_Contains(query_shape, field)` — rows whose indexed geometry is **fully contained within** `query_shape`:

  <SqlLogicTest id="search/geospatial-search/example_003" />

- `ST_Contains(field, query_shape)` — rows whose indexed geometry **fully contains** `query_shape` (e.g. which polygon contains a point):

  <SqlLogicTest id="search/geospatial-search/example_004" />

### Distance predicates

`ST_Distance_Between(field, centroid, min, max [, incl_min [, incl_max]])` matches rows within a geodesic distance range of a centroid. `ST_Distance_Centroid(field, centroid)` compared with a constant in `WHERE`, as in `ST_Distance_Centroid(geo, c) < 500.0`, keeps the rows within that many metres of the centroid. It cannot order or return rows: in `ORDER BY` or a select list it fails with `Inverted index function called outside inverted index context. Use in WHERE clause on a table with an inverted index.` See the [function reference](../reference/sql/functions/search/geo.md).

<DocCallout type="attention">

The indexed column must be `JSON` or `GEOMETRY`. GeoJSON uses `[longitude, latitude]` coordinate order.

</DocCallout>

### How rows are checked

Geo predicates are exact: a row matches only when its stored geometry satisfies the predicate. The [function reference](../reference/sql/functions/search/geo.md) lists the pairs of shapes a predicate rejects or always answers false for. When the predicate is a required condition of the query, it is checked with the query's other filters: `EXPLAIN` lists it under `Table Filter` with `Verify: table filter`, and the `Index Filter` shows the index lookup with `Verify: false`. Under `OR`, under `NOT`, next to `ts_offsets()`, in `ts_dict_agg` and with a vector score, it is checked as the index finds the rows, shown as `Verify: inline`.

## Find shops near a location

The next sections find shops within a radius, inside a distance band and near a location that also matches a name, then bucket every point into a heatmap grid. The shops are a coffee chain scattered across the Bay Area. `geo` is a `GEOMETRY` column indexed with an `encode_geojson` dictionary using `s2point` coding, coordinates run `longitude latitude` and every distance is geodesic metres.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="search/geospatial-search-examples/setup" />

</details>

## Within a radius

[`ST_Distance_Centroid`](../reference/sql/functions/search/geo.md) returns the metres from the indexed point to your location. Compare it to a radius and you have "walkable from the office".

<SqlLogicTest id="search/geospatial-search-examples/example_001" />

## Inside a distance band

[`ST_Distance_Between`](../reference/sql/functions/search/geo.md) takes a min and a max, so it carves out a ring. Here is the "too far to walk but worth a drive" band from one to ten kilometres.

<SqlLogicTest id="search/geospatial-search-examples/example_002" />

## Near and named

Because geometry and text share the index, a location filter and a name match combine into one query with no join. This finds the shop near the office whose name starts with "Sight".

<SqlLogicTest id="search/geospatial-search-examples/example_003" />

## Bucket points into a heatmap grid

A heatmap wants points rolled up into cells: snap every location onto a grid and count what lands in each square. Read each point's coordinates with [`ST_X`](../reference/sql/functions/geometry.md#st_x-function) and `ST_Y`, truncate them to a fixed step and group on the result. That is a full scan rather than an index lookup, but the counts are exact and you pick the cell size. For the cells of a geohash, as in a `geohash_grid`, group on [`ST_GeoHash(geo, 5)`](../reference/sql/functions/geometry.md#st_geohash-function) instead: five characters are a cell of about five kilometres.

### Count points per cell

Truncating each coordinate to a tenth of a degree snaps every point to the south-west corner of a roughly ten kilometre cell. Group on the two truncated values and `count(*)` is the cell density, hottest cell first.

<SqlLogicTest id="search/geospatial-search-examples/example_004" />

### Drop the sparse cells

A heatmap does not care about a cell holding one stray shop. `HAVING count(*) >= 2` keeps only the squares worth painting (`min_doc_count`, if you come from Elastic).

<SqlLogicTest id="search/geospatial-search-examples/example_005" />

### Zoom into a cell

Click the hottest square and you want the shops behind the number. Filter on the same truncated coordinates to list every point in that cell with its exact location.

<SqlLogicTest id="search/geospatial-search-examples/example_006" />

## See also

- [Inverted Index](./index.md) · [Full-Text Search](./full-text-search.md)
- [Geospatial Search Functions](../reference/sql/functions/search/geo.md) — `ST_Intersects`, `ST_Contains`, `ST_Distance_Between`, `ST_Distance_Centroid` and the `<->` operator
- [CREATE TEXT SEARCH DICTIONARY](../reference/sql/statements/create-text-search-dictionary/index.md)
- [`GEOMETRY` data type](../reference/sql/types/geometry.md)
- [Faceted Search](./facets.md): combine a location filter with facet counts over the survivors
