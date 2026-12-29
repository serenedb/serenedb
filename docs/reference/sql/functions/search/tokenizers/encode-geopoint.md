---
redirect_from:
    - /docs/sql/functions/search/tokenizers/encode_geopoint
    - /docs/sql/statements/create_text_search_dictionary/geopoint
title: "encode_geopoint: index points for geo search"
sidebar_label: encode_geopoint
description: "Index points stored as latitude and longitude fields of a JSON value for geospatial search, so rows can be found by region or distance."
split: headings
sidebar_position: 4
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# encode_geopoint: index points for geo search

The `encode_geopoint` template is a geospatial analyzer for the common case where each row is a single point whose coordinates are already stored as latitude and longitude. Rather than requiring [GeoJSON](https://geojson.org/), it reads the two coordinates straight from a JSON value and emits the [S2](http://s2geometry.io/) cell-ID terms that the [inverted index](../../../../../search/index.md) stores and matches — so the column can be queried by region and distance just like a [`encode_geojson`](./encode-geojson.md) column.

**As a function:** `encode_geopoint(value, latitude := [], longitude := [], max_cells := 20, min_level := 4, max_level := 23, level_mod := 1, optimize_for_space := false)` — the value first, then the options in the order below. See [tokenizer functions](./index.md) for how a value, a list and a chain of calls behave.

<SqlLogicTest id="reference/sql/functions/search/tokenizers/encode-geopoint/function_form" />

## How it works

The analyzer pulls a latitude and a longitude out of each indexed JSON value, builds the point and emits one S2 cell-ID term per level as index terms. There are two input shapes:

- **Named fields** — set `LATITUDE` and `LONGITUDE` to the field names, to slash-separated paths such as `loc/lat`, or to lists of path segments such as `['loc', 'lat']`. The value must then be a JSON object; each path segment is looked up by name in any order, and the final field must be a JSON number, so `{"lat": 52.52, "lng": 13.405}` is read but `{"lat": "52.52", "lng": "13.405"}` is not.
- **Coordinate array** — leave both options unset (the default) and the analyzer treats the indexed value as a `[latitude, longitude]` array of exactly two numbers. Note this is `[lat, lng]` order, the reverse of GeoJSON's `[longitude, latitude]`.

`LATITUDE` and `LONGITUDE` must be set together or left unset together — setting only one is an error. Paths are split on `/` with empty segments dropped, so `LATITUDE = '/'` counts as unset. Coordinates outside of `[-180, 180]` and `[-90, 90]` are brought into these ranges, as for a [`GEOGRAPHY`](../../../types/geography.md).

The indexed column must be `JSON`. A `GEOMETRY` or `GEOGRAPHY` column, or such a value given to `ts_lexize`, is rejected for `encode_geopoint`, because the latitude and longitude paths are JSON-only — such a column [is indexed without a dictionary](../../../../../search/geospatial-search.md#creating-a-geospatial-index), and [`encode_geojson`](./encode-geojson.md) analyzes such a value.

A point needs no covering, so `encode_geopoint` emits only ancestor terms: one per S2 level, walking from `MIN_LEVEL` to `MAX_LEVEL` in steps of `LEVEL_MOD`, coarsest first. That is `floor((MAX_LEVEL - MIN_LEVEL) / LEVEL_MOD) + 1` terms — 20 with the defaults. Each term is a `BLOB` of exactly 8 bytes, the big-endian S2 cell ID of the point's ancestor cell at that level, and the level is part of the cell ID, so all the terms of one value are distinct. Because no covering is built, `MAX_CELLS` and `OPTIMIZE_FOR_SPACE` are accepted and range-checked but have no effect. `encode_geopoint` has no `CODING` option: a found row is checked against the original column value, which the index stores.

Geo dictionaries support no [feature flags](../../../statements/create-text-search-dictionary/index.md#feature-flags) — `FREQUENCY`, `POSITION`, `NORM` and `OFFSET` are all rejected at `CREATE TEXT SEARCH DICTIONARY` — and no text options such as `CASE` or `LOCALE` apply.

A value that holds no point — invalid JSON, a value that is not the expected object or array, a missing or non-numeric coordinate field, or an array whose length is not exactly 2 — is indexed without an error. For such a row a spatial predicate is `NULL`, so neither the predicate nor its negation finds it. Called as a function, `encode_geopoint` returns `NULL` for it.

### When to use `encode_geopoint` vs `encode_geojson`

Use `encode_geopoint` when each row is one point held as separate lat/lng fields: it skips GeoJSON assembly and indexes the coordinates directly. Use [`encode_geojson`](./encode-geojson.md) when rows hold arbitrary geometries (polygons, lines), or points already expressed as GeoJSON. Given the same level options both emit the same terms for a point, so a given point is queried identically whichever template indexed it.

## Options

| Option | Type | Default | Description |
|---|---|---|---|
| `LATITUDE` | string | `''` _(array input)_ | Field name, slash path or list of path segments holding the latitude; must be set together with `LONGITUDE` |
| `LONGITUDE` | string | `''` _(array input)_ | Field name, slash path or list of path segments holding the longitude; must be set together with `LATITUDE` |
| `MIN_LEVEL` | integer | `4` | Coarsest S2 cell level indexed (0–30); must be ≤ `MAX_LEVEL` |
| `MAX_LEVEL` | integer | `23` | Finest S2 cell level indexed (0–30); ~1 m precision at level 23 |
| `MAX_CELLS` | integer | `20` | Maximum number of S2 cells in a covering (0–2147483647); no effect on `encode_geopoint` |
| `LEVEL_MOD` | integer | `1` | Level step between the emitted cells, counted up from `MIN_LEVEL` (1, 2 or 3) |
| `OPTIMIZE_FOR_SPACE` | boolean | `false` | Optimize the S2 covering for space rather than speed; no effect on `encode_geopoint` |

## Usage

Create the dictionary naming the coordinate fields; a `USING inverted` index then attaches it to a `JSON` column:

<SqlLogicTest id="reference/sql/functions/search/tokenizers/encode-geopoint/example_001" />

`ts_lexize` shows the cell-ID terms a point expands into. The terms are `BLOB`s, so the example projects them through `hex()`, and the dictionary name has to be a constant — `ts_lexize` refuses a non-constant name for a dictionary that produces `BLOB` terms. Because `encode_geopoint` and `encode_geojson` describe the same physical location, the same point produces identical terms whichever template indexes it — here central Berlin as `{"lat": …, "lng": …}` versus the GeoJSON `[lon, lat]` of [the geojson example](./encode-geojson.md#usage):

<SqlLogicTest id="reference/sql/functions/search/tokenizers/encode-geopoint/example_002" />

For the full indexing-and-query walkthrough — `ST_Intersects`, `ST_Contains` and distance predicates — see [Geospatial Search](../../../../../search/geospatial-search.md).

## See also

- [Geospatial Search](../../../../../search/geospatial-search.md) — index and query points with `ST_*`
- [`encode_geojson`](./encode-geojson.md) — index arbitrary GeoJSON geometries
- [Geospatial Search Functions](../geo.md) — `ST_*` reference
- [CREATE TEXT SEARCH DICTIONARY](../../../statements/create-text-search-dictionary/index.md)
