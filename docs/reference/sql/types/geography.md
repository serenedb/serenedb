---
title: "GEOGRAPHY type: shapes on the globe"
sidebar_label: Geography
description: "Store longitudes and latitudes in GEOGRAPHY columns, whose lines follow the curve of the Earth and may cross the antimeridian or a pole."
split: headings
sidebar_position: 14
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

| Name        | Description         |
| :---------- | :------------------ |
| `GEOGRAPHY` | Shape on the globe  |

A `GEOGRAPHY` value holds the same [seven kinds of shape](./geometry.md#types-of-geometries) as a `GEOMETRY`, with the same `Z` and `M` coordinates. The type decides what lies between two vertices: a `GEOMETRY` is drawn on a flat map, a `GEOGRAPHY` on the Earth. `X` is the longitude and `Y` the latitude, both in degrees.

Use `GEOGRAPHY` for data that spans countries or oceans, comes near a pole or crosses the antimeridian at 180° of longitude. Use [`GEOMETRY`](./geometry.md) for plans, maps in a projection and data within one city, where the flat plane is precise enough, or for the functions that only `GEOMETRY` has.

## Lines and Areas on the Globe

A line runs along the shortest way between its vertices. On a flat map that way is curved: from Frankfurt to San Francisco it passes over Greenland, at 67° north. So the bounding box of a line reaches further towards the pole than its vertices do, and a line from 170° to -170° is 20 degrees wide:

<SqlLogicTest id="reference/sql/types/geography/arcs" />

A ring cuts the globe in two, and the polygon is the smaller part, whether its vertices go clockwise or counterclockwise. A ring around a pole therefore holds the pole.

Two opposite points of the globe have no shortest way between them, so a line from one to the other counts as running everywhere: its bounding box is the whole globe, and its distance to any other shape is 0. Add a vertex in between to say which way it goes.

## Reading and Writing Geographies

`GEOGRAPHY` reads the same WKT and WKB, as text, hexadecimal or `BLOB`, as [`GEOMETRY` does](./geometry.md#types-of-geometries). The function `ST_GeogFromText`, also called `ST_GeographyFromText`, reads WKT, and `ST_GeogFromWKB` reads WKB. `ST_AsText` and `ST_AsWKB` write them:

<SqlLogicTest id="reference/sql/types/geography/input" />

A longitude below -180 or above 180 goes on around the globe, and a latitude beyond a pole comes back from it, on the same meridian:

<SqlLogicTest id="reference/sql/types/geography/wrap" />

The coordinates have to be numbers: a shape with `nan` or an infinite coordinate is an error, and `TRY_CAST` returns `NULL` for it:

<SqlLogicTest id="reference/sql/types/geography/finite" />

A PostgreSQL client gets geographies as hexadecimal EWKB with the SRID of their [coordinate reference system](#coordinate-reference-systems), 4326 for WGS 84, the form PostGIS sends, and a cast to `BLOB` returns the same bytes. The SRID of a projected coordinate system, such as 3857, is an error in the input.

## Casting between GEOMETRY and GEOGRAPHY

A `GEOMETRY` casts implicitly to `GEOGRAPHY`, so a geography column takes geometries, and `UNION` or `COALESCE` over both gives a `GEOGRAPHY`. The coordinates of the geometry are read as degrees. The way back needs an explicit cast, which keeps the coordinates and gives up the curve:

<SqlLogicTest id="reference/sql/types/geography/cast" />

## Coordinate Reference Systems

A `GEOGRAPHY` is in WGS 84, the system of GPS, whose identifier is `OGC:CRS84`. As with [`GEOMETRY`](./geometry.md#coordinate-reference-systems), the type can name another system, as in `GEOGRAPHY('OGC:CRS83')` for NAD 83. It has to be one of longitudes and latitudes: a projected one is an error. Naming WGS 84 gives plain `GEOGRAPHY`:

<SqlLogicTest id="reference/sql/types/geography/crs" />

`GEOGRAPHY(type)` and `GEOGRAPHY(type, srid)` limit a column to one type of shape, [as they do for `GEOMETRY`](./geometry.md#columns-for-one-type-of-geometry): `GEOGRAPHY(Point)` takes only points in WGS 84, and `GEOGRAPHY(LineString, 4269)` only lines in NAD 83.

A cast to a type that names no system keeps the one of its source. A cast between systems is an error, because it wouldn't convert the coordinates: [`ST_Transform`](./geometry.md#working-with-geometries-in-different-coordinate-reference-systems) does. [`ST_SetCRS`](../functions/geometry.md#coordinate-reference-systems) replaces the system and keeps the coordinates as they are.

## Bounding Boxes and Statistics

The `&&` operator tests whether the bounding boxes of two geographies intersect. A box covers the whole shape, curves included, and a range of longitudes may cross the antimeridian. The longitudes -180 and 180 are the same place, and a pole lies on every meridian:

<SqlLogicTest id="reference/sql/types/geography/boxes" />

SereneDB keeps the bounding boxes of a `GEOGRAPHY` column in its statistics, and a `WHERE` clause with `&&` and a constant geography skips the parts of a table that can't match. In the output of `stats()`, `x_min` is the western and `x_max` the eastern end of the longitudes, so `x_min` is the larger number when the box crosses the antimeridian:

<SqlLogicTest id="reference/sql/types/geography/statistics" />

A `GEOGRAPHY` column is [stored](./geometry.md#shredding) as a `GEOMETRY` column is.

## Indexes

An index of a `GEOGRAPHY` column finds the shapes near a constant one, for `ST_DWithin`, `ST_Intersects`, `ST_Covers` and [more](../../../search/geospatial-search.md#spatial-predicates), and the [nearest ones](../../../search/geospatial-search.md#nearest-rows), for `ORDER BY geog <-> shape LIMIT k`. `CREATE INDEX ON places USING gist (geog)` creates it, see [Geospatial Search](../../../search/geospatial-search.md#creating-a-geospatial-index).

## Files

[Parquet](../../../data/formats/parquet.md), [Arrow](../../../data/formats/arrow.md) and [Iceberg](../../../data/formats/iceberg.md) keep the `GEOGRAPHY` type, and write lines as "spherical" edges, the shortest ways on a sphere. The edge algorithms for an ellipsoid that Parquet and Iceberg also have, such as `karney`, read as `GEOGRAPHY` too. The bounding boxes in Iceberg tables and in Parquet files with the native geography type let a query skip data files and row groups, and so do the coordinates of a GeoParquet file that [stores them as numbers](../../../data/formats/parquet.md#geometry-columns).

[GeoJSON](../../../data/formats/json.md#geojson) holds longitudes and latitudes too, and `COPY ... (FORMAT geojson)` writes a `GEOGRAPHY` column as the geometry of the features.

## Functions

-   [Geography functions](../functions/geometry.md#geography-functions) lists the functions that compute on the globe, in meters.
