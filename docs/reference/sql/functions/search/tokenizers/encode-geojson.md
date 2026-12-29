---
redirect_from:
    - /docs/sql/functions/search/tokenizers/encode_geojson
    - /docs/sql/statements/create_text_search_dictionary/geojson
title: "encode_geojson: index shapes for geo search"
sidebar_label: encode_geojson
description: "Index GeoJSON shapes such as polygons and lines for geospatial search with ST_Intersects. Options set the precision of the index and what it stores."
split: headings
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# encode_geojson: index shapes for geo search

The `encode_geojson` template is a geospatial analyzer: instead of breaking text into word tokens, it reads a shape and emits the [S2](http://s2geometry.io/) cell-ID terms that cover it. Those terms are what the [inverted index](../../../../../search/index.md) stores and matches, so a `JSON` column indexed through `encode_geojson` can be queried with spatial predicates such as containment, intersection and distance. A `GEOMETRY` or `GEOGRAPHY` column [is indexed without a dictionary](../../../../../search/geospatial-search.md#creating-a-geospatial-index); it takes this one to change the options of the cells.

**As a function:** `encode_geojson(value, type := 'shape', coding := 'source', max_cells := 20, min_level := 4, max_level := 23, level_mod := 1, optimize_for_space := false)` — the value first, as GeoJSON, `GEOGRAPHY` or `GEOMETRY`, then the options in the order below. See [tokenizer functions](./index.md) for how a value, a list and a chain of calls behave.

<SqlLogicTest id="reference/sql/functions/search/tokenizers/encode-geojson/function_form" />

## How it works

From a `JSON` value the analyzer reads a [GeoJSON](https://geojson.org/) object whose `type` is `Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString`, `MultiPolygon` or `GeometryCollection`. A bare coordinate array such as `[13.405, 52.52]` is also accepted and read as a point, in GeoJSON's `[longitude, latitude]` order. The analyzer approximates each shape with a covering of S2 cells at a range of levels and emits the cell IDs as terms; a query shape is covered the same way, and the rows whose coverings overlap are checked by the predicate itself.

`CODING` says what the check reads. It leaves the emitted terms alone.

- `source` (the default) stores the column value in the index and reads the shape from it again.
- `wkb` stores the shape in the index beside the terms, as `TYPE` reduced it. That saves reading the GeoJSON again, for the disk space of the shapes; the column itself is stored only when the index `INCLUDE`s it.

`TYPE` controls what each shape is reduced to: `shape` (the default) indexes the whole shape, `centroid` only its centroid, and `point` accepts points only — any other shape counts as none. Predicates see what is left: under `centroid`, `ST_Intersects` finds the rows whose centroid lies in the region.

`TYPE` and `CODING` are for `JSON` columns: with a value other than the default, a `GEOMETRY` or `GEOGRAPHY` fails with `the options type and coding are for GeoJSON`.

Terms are `BLOB`s in three forms. An ancestor term is exactly 8 bytes, the big-endian S2 cell ID. A covering term is 9 bytes: a `$` marker byte followed by the same 8 bytes; only a shape that is not a point has covering terms. A term of a single byte marks a shape without cells, such as an empty one, or a shape that some questions have to look at wherever they ask. The cells of a `GEOMETRY` lie on its plane, so they are not those of the same coordinates on the globe.

A point expands to one ancestor term per S2 level, walking from `MIN_LEVEL` to `MAX_LEVEL` in steps of `LEVEL_MOD`, coarsest first. That is `floor((MAX_LEVEL - MIN_LEVEL) / LEVEL_MOD) + 1` terms — 20 with the defaults. A covering emits, in S2 cell order for each of its cells: a covering term while the cell sits below the effective finest level (`MAX_LEVEL` minus `(MAX_LEVEL - MIN_LEVEL) mod LEVEL_MOD`); an ancestor term for the cell itself when it is at that effective level, and unconditionally unless `OPTIMIZE_FOR_SPACE` is set; then ancestor terms for its ancestors, stepping down by `LEVEL_MOD` to `MIN_LEVEL` and stopping as soon as the previous covering cell already covered them. A shape on the globe that does not contain its own centroid has the centroid's levels appended. Terms are not deduplicated, so a cell can repeat where an appended centroid chain meets ancestors already emitted.

Geo dictionaries support no [feature flags](../../../statements/create-text-search-dictionary/index.md#feature-flags) — `FREQUENCY`, `POSITION`, `NORM` and `OFFSET` are all rejected at `CREATE TEXT SEARCH DICTIONARY` — and no text options such as `CASE` or `LOCALE` apply. `@@` fails on a column with a geo dictionary, because it searches for words.

A value that holds no shape — invalid JSON, a missing or non-array `coordinates`, an unrecognized `type`, a shape other than a point under `TYPE = point`, or one without a centroid under `TYPE = centroid` — is indexed without an error. For such a row a spatial predicate is `NULL`, so neither the predicate nor its negation finds it. Called as a function, `encode_geojson` returns `NULL` for it.

Polygons whose rings cross or share an edge are indexed as they are, and a predicate answers for them as it does without an index.

### When to use `encode_geojson` vs `encode_geopoint`

Use `encode_geojson` when rows hold arbitrary geometries — polygons, lines, multi-geometries — or points already expressed as GeoJSON. Reach for [`encode_geopoint`](./encode-geopoint.md) instead when every row is a single point whose latitude and longitude live in two separate fields of a JSON object; it builds the point directly without GeoJSON assembly. Given the same level options both templates emit the same terms for a point, so a point indexed either way is queried identically.

## Options

| Option | Type | Default | Description |
|---|---|---|---|
| `TYPE` | string | `'shape'` | What each shape is reduced to: `shape`, `centroid` or `point` |
| `CODING` | string | `'source'` | What a found row is checked against: `source` (the GeoJSON) or `wkb` (the shape, stored in the index) |
| `MIN_LEVEL` | integer | `4` | Coarsest S2 cell level indexed (0–30); must be ≤ `MAX_LEVEL` |
| `MAX_LEVEL` | integer | `23` | Finest S2 cell level indexed (0–30); ~1 m precision at level 23 |
| `MAX_CELLS` | integer | `20` | Size target for the S2 covering (0–2147483647); only affects shapes that are not points |
| `LEVEL_MOD` | integer | `1` | Level step between the emitted cells, counted up from `MIN_LEVEL` (1, 2 or 3) |
| `OPTIMIZE_FOR_SPACE` | boolean | `false` | Optimize the S2 covering for space rather than speed; only affects shapes that are not points |

`TYPE` and `CODING` values are matched case-insensitively; a value outside the list fails with `invalid value in "type" parameter` or `invalid value in "coding" parameter`. `MAX_CELLS` is a target rather than a hard cap: more cells follow a shape more closely, so queries check fewer rows for nothing, and take more disk. `MIN_LEVEL` takes priority over it, so a shape that is large relative to `MIN_LEVEL` can produce more; one that would need more than four times `MAX_CELLS` is checked by every query instead. Levels outside their range are reported by option name — `geo_json: 'min_level' out of bounds: [0..30].`, `geo_json: 'level_mod' out of bounds: [1..3].`, `geo_json: 'min_level' should be less than or equal to 'max_level'.`

## Usage

Create the dictionary, then attach it to a `JSON` column in a `USING inverted` index. A plain `VARCHAR` column is rejected for geo analyzers.

<SqlLogicTest id="reference/sql/functions/search/tokenizers/encode-geojson/example_001" />

With `CODING = 'wkb'` the index stores the shapes beside their terms:

<SqlLogicTest id="reference/sql/functions/search/tokenizers/encode-geojson/example_002" />

`ts_lexize` shows the cell-ID terms a shape expands into, from GeoJSON text or from a `GEOGRAPHY` or `GEOMETRY` value, as the function form does. The terms are `BLOB`s, so the example projects them through `hex()`, and for GeoJSON text the dictionary name has to be a constant — `ts_lexize` refuses a non-constant name for a dictionary that produces `BLOB` terms from text. Here a single point in central Berlin gives one ancestor cell per level, coarsest first:

<SqlLogicTest id="reference/sql/functions/search/tokenizers/encode-geojson/example_003" />

For the full indexing-and-query walkthrough — `ST_Intersects`, `ST_Contains` and distance predicates over `JSON`, `GEOMETRY` and `GEOGRAPHY` columns — see [Geospatial Search](../../../../../search/geospatial-search.md).

## See also

- [Geospatial Search](../../../../../search/geospatial-search.md) — index and query geometries with `ST_*`
- [`encode_geopoint`](./encode-geopoint.md) — index points from latitude/longitude fields
- [`GEOMETRY`](../../../types/geometry.md) and [`GEOGRAPHY`](../../../types/geography.md) data types
- [Geospatial Search Functions](../geo.md) — `ST_*` reference
- [CREATE TEXT SEARCH DICTIONARY](../../../statements/create-text-search-dictionary/index.md)
