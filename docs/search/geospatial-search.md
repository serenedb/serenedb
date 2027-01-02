---
redirect_from:
    - /docs/sql/indexes/inverted/geospatial-search
    - /docs/cookbook/search/geospatial-search
    - /docs/reference/sql/functions/search/tokenizers/encode-geojson
    - /docs/sql/functions/search/tokenizers/encode_geojson
    - /docs/sql/statements/create_text_search_dictionary/geojson
    - /docs/reference/sql/functions/search/tokenizers/encode-geopoint
    - /docs/sql/functions/search/tokenizers/encode_geopoint
    - /docs/sql/statements/create_text_search_dictionary/geopoint
title: Geospatial Search
description: "Index GEOMETRY and GEOGRAPHY columns, GeoJSON, WKT and coordinates. Find rows near a point or in a region, mix distance with text search, and count points for a heatmap."
sidebar_position: 10
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

# Geospatial Search

"Near me" is a search too. An index of a column of shapes finds which points fall inside a region, which regions contain a location, what lies within a distance and which rows are the nearest, without reading the other rows. It is an [inverted index](./index.md), which keeps shapes next to text, so a distance filter runs on the same index that answers your keyword queries and you can mix the two in one `WHERE`.

The type of the shapes decides what a distance is:

| Type | Shapes are | Distances are | Use it for |
| :--- | :--- | :--- | :--- |
| [`GEOGRAPHY`](../reference/sql/types/geography.md) | on the globe | metres | longitudes and latitudes |
| [`GEOMETRY`](../reference/sql/types/geometry.md) | on a plane | in the units of the coordinates | the coordinates of a map projection, floor plans, any other coordinates |

Places that a table holds in another form, such as [GeoJSON](https://geojson.org/), WKT, WKB or a longitude and a latitude, are indexed [as one of the two](#indexing-geojson).

## Creating a geospatial index

Index a `GEOGRAPHY` or `GEOMETRY` column by its name. The [spatial predicates](#spatial-predicates) use the index whether the query reads the table or the index:

<SqlLogicTest id="search/geospatial-search/example_005" />

`CREATE INDEX ... ON shapes (geo)` creates the same index with `USING gist`, `USING spgist`, `USING inverted` or no `USING` at all, and accepts the operator classes PostGIS has for them, such as `gist_geometry_ops_nd`. `USING inverted` is for an index of [words and shapes together](#near-and-named). It lists a column of shapes by its name alone or with the operator class `geo`, as in `USING inverted (name words, place geo)`. `@@` searches for words, so it fails on shapes.

Shapes of every type are indexed, in any coordinate system or in none, and the coordinates of a `GEOMETRY` may have any size. In WKT, as in GeoJSON, the longitude comes before the latitude. Polygons whose rings cross or share an edge are indexed as they are, and a predicate answers for them as it does without an index. The search is two-dimensional: predicates that compare the Z and M coordinates, such as `ST_3DDWithin`, use the index too, which narrows the search by X and Y alone.

### Indexing a `GEOMETRY` column

The index of a `GEOMETRY` column answers questions on its plane, and, when the coordinates are longitudes and latitudes, questions on the globe. Cast the column to `GEOGRAPHY` in the predicate to ask in metres:

<SqlLogicTest id="search/geospatial-search/example_006" />

<a id="usage"></a>
<a id="when-to-use-encode_geojson-vs-encode_geopoint"></a>
<a id="when-to-use-encode_geopoint-vs-encode_geojson"></a>

### Indexing GeoJSON, WKT, WKB and coordinates {#indexing-geojson}

Places that are not in a column of shapes are indexed through the expression that makes shapes of them. The expression says whether they lie on the globe or on a plane. A [generated column](../reference/sql/statements/create-table.md#generated-columns) computes it once for each row, and queries use the column by its name:

<SqlLogicTest id="search/geospatial-search/example_001" />

These expressions read the usual forms. With `GEOMETRY` in place of `GEOGRAPHY` the shapes lie on a plane:

| The table holds | Expression |
| :--- | :--- |
| GeoJSON in a `JSON` column | `TRY_CAST(doc AS GEOGRAPHY)` |
| WKT, GeoJSON or hexadecimal WKB in a `TEXT` column, also with an SRID | `TRY_CAST(words AS GEOGRAPHY)` |
| WKB in a `BYTEA` column | `TRY_CAST(bytes AS GEOGRAPHY)` |
| a longitude and a latitude in two columns | `ST_Point(lon, lat)::GEOGRAPHY` |
| a latitude and a longitude in two fields of a document, `{"loc": {"lat": 52.52, "lng": 13.405}}` | `ST_Point((doc->'loc'->>'lng')::FLOAT8, (doc->'loc'->>'lat')::FLOAT8)::GEOGRAPHY` |
| a latitude and a longitude in a JSON array, `[52.52, 13.405]` | `ST_Point((doc->>1)::FLOAT8, (doc->>0)::FLOAT8)::GEOGRAPHY` |

`TRY_CAST` gives `NULL` for a value that is not a shape: the row is stored without an error, and neither a spatial predicate nor its negation finds it. With a plain cast, such as `doc::GEOGRAPHY`, the value fails the `INSERT`, and rows that are in the table already fail the `CREATE INDEX`.

A GeoJSON shape is a `Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString`, `MultiPolygon` or `GeometryCollection`, with coordinates in the order `[longitude, latitude]`. The direction of a ring has no meaning.

A shape in the query may be written as GeoJSON or as WKT, whatever the table holds.

### Shapes stored in the index {#indexing-latitudelongitude-with-encode_geopoint}

The index can also keep the shapes itself, which leaves the table as it is. List the expression a second time with `included()`, and write the same expression in the queries. Here it makes a point of two fields of a document:

<SqlLogicTest id="search/geospatial-search/example_007" />

A geospatial index checks the rows it finds against stored shapes, which are in a column of its table or in the index. `CREATE INDEX` fails for an expression that is not listed with `included()`, and for a column of a [view](./views.md) that is neither `INCLUDE`d nor listed with `included()`, with `a geo index checks the rows it finds against stored shapes`.

<a id="how-it-works"></a>

### Long and uneven shapes {#options}

The index keeps the area of a shape as a few cells of a grid, which for a `GEOGRAPHY` are the cells of [S2](http://s2geometry.io/). A long or an uneven shape, such as a river, fills little of its cells, so queries read it for nothing more often than a building. More cells follow a shape more closely and take more disk:

<SqlLogicTest id="search/geospatial-search/example_009" />

| Option | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `max_cells` | integer | `-1` | The most cells of one shape, from 1 to 1024. With `-1` the server chooses: 4 for a polygon with few corners, 8 for any other shape. A point has one cell, whatever the option says. |

The option changes how fast a search is and how large the index is, never an answer. Any other value, and an option of another name, fail the `CREATE INDEX`.

## Spatial predicates

The index answers a predicate between the indexed column and a constant, in either order. The column may also be an indexed expression.

| Question | `GEOMETRY` | `GEOGRAPHY` |
| :--- | :--- | :--- |
| How do two shapes relate? | `ST_Intersects`, `ST_Contains`, `ST_ContainsProperly`, `ST_Within`, `ST_WithinProperly`, `ST_Covers`, `ST_CoveredBy`, `ST_Crosses`, `ST_Overlaps`, `ST_Touches`, `ST_Equals`, `ST_OrderingEquals`, `ST_Disjoint`, `ST_3DIntersects`, `ST_Relate` with a pattern that needs something in common, `=` and `<>` | `ST_Intersects`, `ST_Covers`, `ST_CoveredBy`, `=` and `<>` |
| Are they within a distance? | `ST_DWithin`, `ST_DFullyWithin`, `ST_3DDWithin`, `ST_3DDFullyWithin` | `ST_DWithin`, `ST_Distance_Between` |
| How far are they apart? | `ST_Distance`, `ST_3DDistance`, `ST_MaxDistance`, `ST_3DMaxDistance`, `ST_HausdorffDistance`, `ST_FrechetDistance`, `<->`, `<<->>`, and `<#>` between their boxes | `ST_Distance`, `ST_DistanceSphere`, `ST_DistanceSpheroid`, `ST_Distance_Centroid`, `<->` |
| How do their boxes relate? | `&&`, `~`, `@`, `~=`, and the operators for three and more dimensions: `&&&`, `~~`, `@@`, `~~=`, `&/&`, `@>>`, `<<@`, `~==` | |
| Is the box of one beside the other? | `<<`, `&<`, `&>`, `>>`, `<<\|`, `&<\|`, `\|&>` and `\|>>` | |

A distance is compared with a constant by `<`, `<=`, `=`, `<>`, `>`, `>=` or `BETWEEN`. The index also answers the negation of each predicate, and combinations with `AND` and `OR`.

Predicates between two columns are not looked up in the index.

### `ST_Intersects`

`ST_Intersects(field, shape)` matches rows whose shape shares any space with the query `shape` — the query in [Indexing GeoJSON, WKT, WKB and coordinates](#indexing-geojson) finds every point and polygon intersecting that region. Intersection with a `Point` matches the polygons that cover it:

<SqlLogicTest id="search/geospatial-search/example_002" />

`ST_Intersects` is commutative — the field and shape arguments may be swapped.

### `ST_Covers` and `ST_Contains` {#st_contains}

`ST_Covers` is directional, so argument order matters:

- `ST_Covers(query_shape, field)` — rows whose shape is **fully contained within** `query_shape`:

  <SqlLogicTest id="search/geospatial-search/example_003" />

- `ST_Covers(field, query_shape)` — rows whose shape **fully contains** `query_shape` (e.g. which polygon contains a point):

  <SqlLogicTest id="search/geospatial-search/example_004" />

`ST_CoveredBy(a, b)` is `ST_Covers(b, a)`. A `GEOMETRY` also has [`ST_Contains`](../reference/sql/functions/search/geo.md#st_contains) and `ST_Within`, for which a shape on the boundary alone is not contained.

### Distance predicates

`ST_DWithin(field, shape, distance)` matches the rows within a distance of a shape, measured between the nearest points of the two. `ST_Distance(field, shape)` compared with a constant does the same for any comparison, as in `ST_Distance(geo, shape) BETWEEN 1000 AND 10000`.

`ST_Distance_Between(field, centroid, min, max [, incl_min [, incl_max]])` and `ST_Distance_Centroid(field, centroid)` measure between the centroids of the two shapes, in metres on a sphere. For points the centroid is the point. See the [function reference](../reference/sql/functions/search/geo.md).

<DocCallout type="attention">

GeoJSON and WKT use `[longitude, latitude]` coordinate order.

</DocCallout>

### Nearest rows

`ORDER BY field <-> shape LIMIT k` returns the `k` rows nearest to a constant shape. The index looks around the shape, farther and farther away, until no other row can be nearer than the `k` rows it has found:

<SqlLogicTest id="search/geospatial-search/example_008" />

Every distance of the table above works in place of `<->`. The query may have a `WHERE`, an `OFFSET` and more sort keys, which decide between rows at the same distance. Rows without a distance, such as `NULL` and empty shapes, come last.

`EXPLAIN` shows the search as `Nearest`. When `k` is a large part of the table, or few rows near the shape pass the `WHERE`, reading the whole table is faster, and the query does that.

### How rows are checked

A query returns the same rows with the index and without it: the index finds the rows whose shapes may match, and the predicate decides about them. Shapes that lie well inside the searched area need no check, which makes wide searches faster. In a `GEOGRAPHY` column, large shapes with parts far apart, or with a centroid that lies aside of them, are always checked. `Rows Certain` in the output of [`EXPLAIN ANALYZE`](../analytics/performance/query-plans.md) counts these rows. When the predicate is a required condition of the query, it is checked with the query's other filters: `EXPLAIN` lists it under `Table Filter` with `Verify: table filter`, and the `Index Filter` shows the index lookup with `Verify: false`. Under `OR`, under `NOT`, next to `ts_offsets()`, in `ts_dict_agg` and with a vector score, it is checked as the index finds the rows, shown as `Verify: inline`. `Cells: all` says that every row has to be checked, because the constant is empty or not finite.

## Find shops near a location

The next sections find shops within a radius, the closest ones, those inside a distance band and those near a location that also match a name, then bucket every point into a heatmap grid. The shops are a coffee chain scattered across the Bay Area. `geo` is a `GEOGRAPHY` column that shares an index with the names, coordinates run `longitude latitude` and every distance is geodesic metres.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="search/geospatial-search-examples/setup" />

</details>

## Within a radius

[`ST_DWithin`](../reference/sql/functions/geometry.md#geography-distances) keeps the rows within a distance of your location. A radius of a kilometre is "walkable from the office".

<SqlLogicTest id="search/geospatial-search-examples/example_001" />

## The closest ones

A radius may hold no shop at all, or hundreds. Sort by the distance and take as many as you need when only the closest matter.

<SqlLogicTest id="search/geospatial-search-examples/example_007" />

## Inside a distance band

[`ST_Distance`](../reference/sql/functions/geometry.md#geography-distances) with `BETWEEN` carves out a ring. Here is the "too far to walk but worth a drive" band from one to ten kilometres.

<SqlLogicTest id="search/geospatial-search-examples/example_002" />

## Near and named

Because geometry and text share the index, a location filter and a name match combine into one query with no join. This finds the shop near the office whose name starts with "Sight".

<SqlLogicTest id="search/geospatial-search-examples/example_003" />

## Bucket points into a heatmap grid

A heatmap wants points rolled up into cells: snap every location onto a grid and count what lands in each square. Cast each point to `GEOMETRY` to read its coordinates with [`ST_X`](../reference/sql/functions/geometry.md#st_x-function) and `ST_Y`, truncate them to a fixed step and group on the result. That is a full scan rather than an index lookup, but the counts are exact and you pick the cell size. For the cells of a geohash, as in a `geohash_grid`, group on [`ST_GeoHash(geo::GEOMETRY, 5)`](../reference/sql/functions/geometry.md#st_geohash-function) instead: five characters are a cell of about five kilometres.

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
- [Geospatial Search Functions](../reference/sql/functions/search/geo.md) — `ST_Intersects`, `ST_Contains`, `ST_Covers`, `ST_Distance_Between`, `ST_Distance_Centroid` and the `<->` operator
- [Functions of a `GEOMETRY`](../reference/sql/functions/geometry.md) and [of a `GEOGRAPHY`](../reference/sql/functions/geometry.md#geography-functions)
- [CREATE TEXT SEARCH DICTIONARY](../reference/sql/statements/create-text-search-dictionary/index.md)
- [`GEOMETRY`](../reference/sql/types/geometry.md) and [`GEOGRAPHY`](../reference/sql/types/geography.md) data types
- [Faceted Search](./facets.md): combine a location filter with facet counts over the survivors
