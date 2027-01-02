---
redirect_from:
    - /docs/sql/functions/geometry
title: "Geometry functions: build, measure, test"
sidebar_label: Geometry Functions
description: "Build shapes, test relations such as ST_Intersects, measure distances and transform coordinates with ST_ functions on GEOMETRY and GEOGRAPHY values. Lists the differences from PostGIS."
split: headings
sidebar_position: 16
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

This section describes the built-in functions for [`GEOMETRY`](../types/geometry.md) and [`GEOGRAPHY`](../types/geography.md) values.

Function names, arguments and results follow PostGIS. [Differences from PostGIS](#differences-from-postgis) at the end of this page lists where they don't.

A function of a `GEOMETRY` computes on the flat plane, in the units of the coordinates. [Geography Functions](#geography-functions) lists the functions that also take a `GEOGRAPHY` and then compute on the globe, in meters. For any other function, cast a `GEOGRAPHY` to `GEOMETRY`: it then computes on the flat plane, in degrees.

## Rules for All Functions {#rules-for-all-functions}

#### Shapes as text {#shapes-as-text}

A function that takes a geometry also takes it as text or as WKB in a `BYTEA`, both as a constant and from a column, in every form that a [cast to `GEOMETRY`](../types/geometry.md#types-of-geometries) reads:

<SqlLogicTest id="reference/sql/functions/geometry/shape_as_text" />

A constant keeps the SRID it starts with, as in `ST_Transform('SRID=4326;POINT(13.4 52.5)', 3857)`. The shapes of a `TEXT` column have none.

`ST_Intersects`, `ST_Contains` and [some other functions](./search/geo.md) also take shapes as GeoJSON in a `JSON` argument.

#### NULL, empty and broken shapes {#null-empty-and-broken-shapes}

-   A `NULL` argument gives `NULL`. Aggregates skip `NULL`s.
-   An empty geometry has no place: it intersects nothing, and its distance to anything is `NULL`.
-   Neither has a vertex whose X or Y is `nan`, nor a line towards an infinite one. Comparisons and distances leave such vertices out: a line has a gap there, and a ring closes without them. A length or an area with one is `nan`. Functions that make a new geometry from the vertices of another one, such as `ST_Union` and `ST_Buffer`, raise an error. A `GEOGRAPHY` can't have such a vertex.
-   A geometry that [`ST_IsValid`](#st_isvalid-function) rejects gives a result without an error where that is possible, but it need not be a meaningful one.

#### Z and M {#z-and-m}

Functions compute with X and Y, unless their name has `3D` in it. The others keep the Z and M of the vertices they return, or describe what happens to them.

## Geometry Operators

These operators compare or measure two shapes. Comparing boxes is much faster than comparing the shapes themselves, and a filter that compares a column with a constant box skips the parts of the table that can't match.

| Operator | Returns |
| :------- | :------ |
| `a && b` | Whether the bounding boxes share a point |
| `a ~ b`, `a @ b` | Whether the box of `a` covers that of `b`, or `b` that of `a` |
| `a ~= b` | Whether both have the same box |
| `a << b`, `a >> b` | Whether the box of `a` is to the left or to the right of that of `b` |
| `a &< b`, `a &> b` | Whether the box of `a` doesn't extend to the right or to the left of that of `b` |
| `a <<\| b`, `a \|>> b` | Whether the box of `a` is below or above that of `b` |
| `a &<\| b`, `a \|&> b` | Whether the box of `a` doesn't extend above or below that of `b` |
| `a &&& b`, `a ~~ b`, `a @@ b`, `a ~~= b` | As `&&`, `~`, `@` and `~=`, in all axes that both have, Z and M included |
| `a &/& b`, `a @>> b`, `a <<@ b`, `a ~== b` | As `&&`, `~`, `@` and `~=`, in X, Y and Z, which is 0 for a shape without it |
| `a <-> b` | The [distance](#st_distance-function) between the shapes |
| `a <#> b` | The distance between their boxes |
| `a <<->> b` | The distance in all axes that both have |
| `a \|=\| b` | How close two [tracks](#st_closestpointofapproach-function) come to each other |

`&&` and `<->` take `GEOGRAPHY` values too, and `<->` is then the distance in meters on a sphere. Each operator is also a function with the name it has in PostGIS, such as `geometry_overlaps` for `&&`.

<SqlLogicTest id="reference/sql/functions/geometry/geometry_operators" />

`&&` compares the boxes of shapes in different coordinate reference systems, which [`ST_Intersects_Extent`](#st_intersects_extent-function) rejects. A `nan` coordinate leaves that axis of a box unbounded for it.

With Z, two shapes can be apart whose boxes meet in the plane:

<SqlLogicTest id="reference/sql/functions/geometry/geometry_operators_nd" />

#### Nearest neighbors {#nearest-neighbors}

Sort by `<->` to get the nearest shapes. An [index of the column](../../../search/geospatial-search.md#nearest-rows) finds them without reading the other rows:

<SqlLogicTest id="reference/sql/functions/geometry/nearest" />

To find the nearest rows of a table for every row of another one, see [below](#nearest-rows-for-every-row).

## Constructing Geometries

| Name | Description |
| :--- | :---------- |
| [`ST_Point(x, y[, srid])`](#st_point-function) | Creates a point from an X and a Y coordinate |
| [`ST_PointZ(x, y, z[, srid])`, `ST_PointM(x, y, m[, srid])`, `ST_PointZM(x, y, z, m[, srid])`](#st_makepoint-function) | Creates a point with Z, M or both |
| [`ST_MakePoint(x, y[, z[, m]])`, `ST_MakePointM(x, y, m)`](#st_makepoint-function) | Creates a point from two to four coordinates |
| [`ST_MakeLine(start, end)`](#st_makeline-function) | Creates a line from two points or lines |
| [`ST_MakeLine(geoms)`](#st_makeline-list-function) | Creates a line through a list of points and lines |
| [`ST_MakeLine(geom)`](#st_makeline-aggregate) | Aggregate: creates a line through the points of a group |
| [`ST_LineFromMultiPoint(points)`](#st_polygon-function) | Creates a line through the points of a `MULTIPOINT` |
| [`ST_MakePolygon(shell[, holes])`](#st_makepolygon-function) | Creates a polygon from a closed ring, optionally with holes |
| [`ST_Polygon(shell, srid)`](#st_polygon-function) | Creates a polygon with an SRID from a closed ring |
| [`ST_MakeEnvelope(min_x, min_y, max_x, max_y[, srid])`](#st_makeenvelope-function) | Creates a rectangular polygon from minimum and maximum bounds |
| [`ST_Collect(geoms)`](#st_collect-function) | Collects geometries into a multi-geometry |
| [`ST_Collect(geom)`](#st_collect-aggregate) | Aggregate: collects the geometries of a group |
| [`ST_Points(geom)`](#st_points-function) | Collects every vertex of a geometry into a `MULTIPOINT` |
| [`ST_Multi(geom)`](#st_multi-function) | Wraps a single geometry in the matching multi-geometry |
| [`ST_SquareGrid(size, bounds)`, `ST_HexagonGrid(size, bounds)`](#st_squaregrid-function) | Returns the cells of a grid that cover a geometry, as rows |
| [`ST_Square(size, i, j[, origin])`, `ST_Hexagon(size, i, j[, origin])`](#st_squaregrid-function) | Returns one cell of a grid |
| [`ST_GeneratePoints(area, npoints[, seed])`](#st_generatepoints-function) | Returns random points in polygons |

#### `ST_Point(x, y[, srid])` {#st_point-function}

Creates a point from an X and a Y coordinate, in the coordinate reference system with the number `srid` if there is one.

<SqlLogicTest id="reference/sql/functions/geometry/st_point" />

#### `ST_MakePoint(x, y[, z[, m]])` {#st_makepoint-function}

Creates a point from two, three or four coordinates. `ST_MakePointM` takes an M in place of the Z. The point is `NULL` when one of the coordinates is. `ST_PointZ`, `ST_PointM` and `ST_PointZM` do the same and take an SRID as their last argument.

<SqlLogicTest id="reference/sql/functions/geometry/st_makepoint" />

#### `ST_MakeLine(start, end)` {#st_makeline-function}

Creates a line from the point `start` to the point `end`. Either can be a line too, whose points are then all part of the result.

<SqlLogicTest id="reference/sql/functions/geometry/st_makeline" />

#### `ST_MakeLine(geoms)` {#st_makeline-list-function}

Creates a line through a list of points, multipoints and lines, in list order. Where a line starts at the point before it, that point isn't repeated. `NULL` and other geometries in the list are skipped, and a list without any point, multipoint or line gives `NULL`.

#### `ST_MakeLine(geom)` {#st_makeline-aggregate}

As an aggregate, creates a line through the points of a group. Give the order with `ORDER BY` inside the call:

<SqlLogicTest id="reference/sql/functions/geometry/st_makeline_aggregate" />

#### `ST_MakePolygon(shell[, holes])` {#st_makepolygon-function}

Creates a polygon from the closed ring `shell`. The optional `holes` supplies a list of interior rings.

<SqlLogicTest id="reference/sql/functions/geometry/st_makepolygon" />

#### `ST_Polygon(shell, srid)` {#st_polygon-function}

Creates a polygon from a closed line, in the coordinate reference system with the number `srid`. `ST_LineFromMultiPoint` creates a line through the points of a `MULTIPOINT`, in their order.

<SqlLogicTest id="reference/sql/functions/geometry/st_polygon" />

#### `ST_MakeEnvelope(min_x, min_y, max_x, max_y[, srid])` {#st_makeenvelope-function}

Creates a rectangular polygon from `min_x`, `min_y`, `max_x` and `max_y`.

<SqlLogicTest id="reference/sql/functions/geometry/st_makeenvelope" />

#### `ST_Collect(geoms)` {#st_collect-function}

Collects an array of geometries, or two geometries given as two arguments, into one geometry. Geometries of one type become the matching multi-geometry, mixed types become a `GEOMETRYCOLLECTION`. `NULL` elements are skipped, and an empty array or an array of only `NULL`s yields `NULL`, as in PostGIS. Empty geometries are kept.

<SqlLogicTest id="reference/sql/functions/geometry/st_collect" />

#### `ST_Collect(geom)` {#st_collect-aggregate}

As an aggregate, collects the geometries of a group. `ST_MemCollect` is another name for it. [`ST_Union`](#st_union-aggregate) merges what overlaps, `ST_Collect` doesn't.

<SqlLogicTest id="reference/sql/functions/geometry/st_collect_aggregate" />

#### `ST_Points(geom)` {#st_points-function}

Collects every vertex of a geometry into a `MULTIPOINT`.

<SqlLogicTest id="reference/sql/functions/geometry/st_points" />

#### `ST_Multi(geom)` {#st_multi-function}

Wraps a single geometry in the matching multi-geometry. A geometry that is already a multi-geometry is returned unchanged. An empty geometry gives an empty multi-geometry.

<SqlLogicTest id="reference/sql/functions/geometry/st_multi" />

#### `ST_SquareGrid(size, bounds)` {#st_squaregrid-function}

Returns the squares with sides of `size` that cover the bounding box of a geometry, a row for each with its numbers `i` and `j` in the grid. The grid starts at the origin of the coordinate system, so the cells for different bounds fit together.

<SqlLogicTest id="reference/sql/functions/geometry/st_squaregrid" />

`ST_HexagonGrid(size, bounds)` returns hexagons whose sides are `size` long. Joined to a table, a grid counts what lies in each cell:

<SqlLogicTest id="reference/sql/functions/geometry/st_hexagongrid" />

`ST_Square(size, i, j[, origin])` and `ST_Hexagon(size, i, j[, origin])` return a single cell, of a grid that starts at the point `origin` if there is one.

#### `ST_GeneratePoints(area, npoints[, seed])` {#st_generatepoints-function}

Returns `npoints` points at random places in polygons as a `MULTIPOINT`, at most 100 million. The same `seed`, a number above 0, gives the same points again.

<SqlLogicTest id="reference/sql/functions/geometry/st_generatepoints" />

## Reading and Writing Formats

| Name | Description | Aliases |
| :--- | :---------- | :------ |
| [`ST_GeomFromText(wkt[, srid])`](#st_geomfromtext-function) | Creates a geometry from Well-Known Text (WKT) | `ST_GeometryFromText`, `ST_WKTToSQL` |
| [`ST_GeomFromEWKT(ewkt)`](#st_geomfromewkt-function) | Creates a geometry from WKT with an SRID | `GeomFromEWKT` |
| [`ST_PointFromText(wkt[, srid])` and others](#st_pointfromtext-function) | Creates a geometry of one type | |
| [`ST_GeomFromWKB(wkb[, srid])`](#st_geomfromwkb-function) | Creates a geometry from Well-Known Binary (WKB) | `ST_WKBToSQL` |
| [`ST_GeomFromEWKB(ewkb)`](#st_geomfromewkt-function) | Creates a geometry from WKB with an SRID | `GeomFromEWKB` |
| [`ST_GeomFromGeoJSON(geojson)`](#st_geomfromgeojson-function) | Creates a geometry from a GeoJSON object | |
| [`ST_GeomFromGML(gml[, srid])`](#st_geomfromgml-function) | Creates a geometry from GML | `ST_GMLToSQL` |
| [`ST_GeomFromKML(kml)`](#st_geomfromgml-function) | Creates a geometry from KML | |
| [`ST_GeomFromMARC21(marcxml)`](#st_asmarc21-function) | Creates a geometry from a MARC21/XML record | |
| [`ST_GeomFromTWKB(twkb)`](#st_astwkb-function) | Creates a geometry from TWKB | |
| [`ST_LineFromEncodedPolyline(text[, precision])`](#st_asencodedpolyline-function) | Creates a line from an encoded polyline | |
| [`ST_PointFromGeoHash(geohash[, precision])`, `ST_GeomFromGeoHash`, `ST_Box2dFromGeoHash`](#st_geohash-function) | Returns the center or the cell of a GeoHash | |
| [`ST_GeogFromText(wkt)`](#st_geogfromtext-function) | Creates a geography from Well-Known Text (WKT) | `ST_GeographyFromText` |
| [`ST_GeogFromWKB(wkb)`](#st_geogfromwkb-function) | Creates a geography from Well-Known Binary (WKB) | |
| [`ST_AsWKT(geom[, maxdecimaldigits])`](#st_aswkt-function) | Returns the Well-Known Text (WKT) representation | `ST_AsText` |
| [`ST_AsEWKT(geom[, maxdecimaldigits])`](#st_asewkt-function) | Returns WKT with the SRID | |
| [`ST_AsWKB(geom[, byte_order])`](#st_aswkb-function) | Returns the Well-Known Binary (WKB) representation | `ST_AsBinary` |
| [`ST_AsEWKB(geom[, byte_order])`](#st_asewkt-function) | Returns WKB with the SRID | |
| [`ST_AsHEXEWKB(geom[, byte_order])`](#st_ashexewkb-function) | Returns the EWKB representation as a hexadecimal string | |
| [`ST_AsGeoJSON(geom[, maxdecimaldigits, options])`](#st_asgeojson-function) | Returns the GeoJSON representation | |
| [`ST_AsGeoJSON(row[, geom_column, maxdecimaldigits, pretty_bool, id_column])`](#st_asgeojson-row-function) | Returns a row as a GeoJSON feature | |
| [`ST_AsSVG(geom[, rel, maxdecimaldigits])`](#st_assvg-function) | Returns the SVG path data for the geometry | |
| [`ST_AsGML([version, ]geom[, maxdecimaldigits, options, nprefix, id])`](#st_asgml-function) | Returns the GML representation | |
| [`ST_AsKML(geom[, maxdecimaldigits, nprefix])`](#st_askml-function) | Returns the KML representation | |
| [`ST_AsX3D(geom[, maxdecimaldigits, options])`](#st_asx3d-function) | Returns an X3D node | |
| [`ST_AsMARC21(geom[, format])`](#st_asmarc21-function) | Returns the bounding box as a MARC21/XML record | |
| [`ST_AsTWKB(geom[, prec, prec_z, prec_m, with_sizes, with_boxes])`](#st_astwkb-function) | Returns the compact binary form TWKB | |
| [`ST_AsEncodedPolyline(line[, precision])`](#st_asencodedpolyline-function) | Returns a line as an encoded polyline | |
| [`ST_GeoHash(geom[, maxchars])`](#st_geohash-function) | Returns the GeoHash of a longitude and latitude | |
| [`ST_AsLatLonText(point[, format])`](#st_aslatlontext-function) | Returns a longitude and latitude in degrees, minutes and seconds | |
| [`ST_AsGeobuf(row[, geom_name])`](#st_asgeobuf-function) | Aggregate: returns rows as a Geobuf document | |
| [`ST_AsFlatGeobuf(row[, index, geom_name])`](#st_asgeobuf-function) | Aggregate: returns rows as a FlatGeobuf file | |
| [`ST_AsMVT(row, ...)`](#st_asmvt-function) | Aggregate: returns rows as a layer of a vector tile | |

Files are read and written without these functions: see [Shapefile](../../../data/formats/shapefile.md), [FlatGeobuf](../../../data/formats/flatgeobuf.md) and [OpenStreetMap](../../../data/formats/osm.md).

#### `ST_GeomFromText(wkt[, srid])` {#st_geomfromtext-function}

Creates a geometry from Well-Known Text (WKT), or any other text that a [cast to `GEOMETRY`](../types/geometry.md#types-of-geometries) reads. A coordinate too large for a `DOUBLE` becomes infinity, and text that can't be read is an error that gives the offset of the problem. Aliases: `ST_GeometryFromText`, `ST_WKTToSQL`.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromtext" />

`TRY` gives `NULL` instead of an error for text that does not parse.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromtext_try" />

#### `ST_GeomFromEWKT(ewkt)` {#st_geomfromewkt-function}

Creates a geometry from WKT that starts with an SRID. The SRID becomes part of the type of the result, so it counts for a constant only. `ST_GeomFromEWKB(ewkb)` does the same for WKB with an SRID.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromewkt" />

#### `ST_PointFromText(wkt[, srid])` {#st_pointfromtext-function}

Creates a point, or `NULL` when the text holds another type of geometry. There is such a function for every type:

| Type | From WKT | From WKB |
| :--- | :------- | :------- |
| `POINT` | `ST_PointFromText` | `ST_PointFromWKB` |
| `LINESTRING` | `ST_LineFromText` | `ST_LineFromWKB`, `ST_LinestringFromWKB` |
| `POLYGON` | `ST_PolygonFromText`, `ST_PolyFromText` | `ST_PolygonFromWKB`, `ST_PolyFromWKB` |
| `MULTIPOINT` | `ST_MPointFromText`, `ST_MultiPointFromText` | `ST_MPointFromWKB`, `ST_MultiPointFromWKB` |
| `MULTILINESTRING` | `ST_MLineFromText`, `ST_MultiLineStringFromText` | `ST_MLineFromWKB`, `ST_MultiLineFromWKB` |
| `MULTIPOLYGON` | `ST_MPolyFromText`, `ST_MultiPolygonFromText` | `ST_MPolyFromWKB`, `ST_MultiPolyFromWKB` |
| `GEOMETRYCOLLECTION` | `ST_GeomCollFromText` | `ST_GeomCollFromWKB` |

<SqlLogicTest id="reference/sql/functions/geometry/st_pointfromtext" />

`ST_BdPolyFromText(wkt, srid)` and `ST_BdMPolyFromText(wkt, srid)` create a polygon and a `MULTIPOLYGON` from the closed lines of a `MULTILINESTRING`.

#### `ST_GeomFromWKB(wkb[, srid])` {#st_geomfromwkb-function}

Creates a geometry from Well-Known Binary (WKB) representation. WKB whose parts have different dimensions, or that has a part its type can't hold, such as a line in a `MULTIPOINT`, is an error. Alias: `ST_WKBToSQL`.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromwkb" />

#### `ST_GeomFromGeoJSON(geojson)` {#st_geomfromgeojson-function}

Creates a geometry from a GeoJSON object, in EPSG:4326 unless it names another coordinate reference system. In a column, whose rows all have one system, that is an error. A cast of `JSON` to `GEOMETRY` reads the same. A line with a single position, and a ring that isn't closed or has fewer than four positions, is an error, as in WKT.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromgeojson" />

#### `ST_GeomFromGML(gml[, srid])` {#st_geomfromgml-function}

Creates a geometry from GML 2 or GML 3, in the coordinate reference system that `srsName` gives. A `srid` other than 0 names another one instead, without a change of the coordinates, and is needed for a column of documents, whose systems aren't known in advance. Coordinates are read as X, Y, except with an `srsName` in the form `urn:ogc:def:crs:EPSG::4326`, which has them in the order of that system. Curves are not supported. Alias: `ST_GMLToSQL`. `ST_GeomFromKML(kml)` creates a geometry from KML, which always has longitudes and latitudes, and closes a ring that isn't closed.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromgml" />

#### `ST_GeogFromText(wkt)` {#st_geogfromtext-function}

Creates a [`GEOGRAPHY`](../types/geography.md) from Well-Known Text (WKT), which may start with `SRID=4326;`. Longitudes and latitudes beyond the globe wrap onto it. Alias: `ST_GeographyFromText`.

<SqlLogicTest id="reference/sql/functions/geometry/st_geogfromtext" />

#### `ST_GeogFromWKB(wkb)` {#st_geogfromwkb-function}

Creates a [`GEOGRAPHY`](../types/geography.md) from Well-Known Binary (WKB), as `ST_GeogFromText` does from WKT.

<SqlLogicTest id="reference/sql/functions/geometry/st_geogfromwkb" />

#### `ST_AsWKT(geom[, maxdecimaldigits])` {#st_aswkt-function}

Returns the Well-Known Text (WKT) representation of the geometry, with at most `maxdecimaldigits` digits after the decimal point, 15 by default. Alias: `ST_AsText`.

<SqlLogicTest id="reference/sql/functions/geometry/st_aswkt" />

#### `ST_AsEWKT(geom[, maxdecimaldigits])` {#st_asewkt-function}

Returns WKT that starts with the SRID, if there is one. It doesn't tell the Z and M of an empty member, so a geometry that has one can only be read back from WKT, WKB or EWKB. `ST_AsEWKB(geom[, byte_order])` returns WKB with the SRID, which is also what a cast to `BYTEA` gives.

<SqlLogicTest id="reference/sql/functions/geometry/st_asewkt" />

#### `ST_AsWKB(geom[, byte_order])` {#st_aswkb-function}

Returns the Well-Known Binary (WKB) representation of the geometry, in the byte order `NDR` (little-endian), the default, or `XDR` (big-endian). Alias: `ST_AsBinary`.

<SqlLogicTest id="reference/sql/functions/geometry/st_aswkb" />

<a id="st_ashexwkb-function"></a>

#### `ST_AsHEXEWKB(geom[, byte_order])` {#st_ashexewkb-function}

Returns the EWKB representation of the geometry, WKB with the SRID in it, as a hexadecimal string.

<SqlLogicTest id="reference/sql/functions/geometry/st_ashexewkb" />

#### `ST_AsGeoJSON(geom[, maxdecimaldigits, options])` {#st_asgeojson-function}

Returns the GeoJSON representation of the geometry, with at most `maxdecimaldigits` digits after the decimal point, 9 by default.

<SqlLogicTest id="reference/sql/functions/geometry/st_asgeojson" />

`options` is a sum of these numbers:

| Option | Adds |
| :----- | :--- |
| 1 | The bounding box, as `bbox` |
| 2 | The coordinate reference system in the short form, such as `EPSG:3857` |
| 4 | The coordinate reference system in the long form, such as `urn:ogc:def:crs:EPSG::3857` |
| 8 | The short form unless it is EPSG:4326, the default for a geometry |

<SqlLogicTest id="reference/sql/functions/geometry/st_asgeojson_options" />

#### `ST_AsGeoJSON(row[, geom_column, maxdecimaldigits, pretty_bool, id_column])` {#st_asgeojson-row-function}

Returns a row as a GeoJSON `Feature`: its geometry, and its other columns as `properties`. `row` is the alias of a table or subquery.

<SqlLogicTest id="reference/sql/functions/geometry/st_asgeojson_row" />

`geom_column` names the geometry column, the first one by default, and `id_column` a column that becomes the `id` of the feature. With `pretty_bool`, the output has line breaks.

#### `ST_AsSVG(geom[, rel, maxdecimaldigits])` {#st_assvg-function}

Returns the geometry as SVG path data, with absolute coordinates or, when `rel` is 1, relative ones, and at most `maxdecimaldigits` digits after the decimal point, 15 by default. A point becomes the `cx` and `cy` attributes, or `x` and `y` when `rel` is 1. Y is negated, because it grows downwards in SVG. Relative steps are the differences of the rounded points, so rounding errors don't add up along a path. Empty parts write nothing.

<SqlLogicTest id="reference/sql/functions/geometry/st_assvg" />

#### `ST_AsGML([version, ]geom[, maxdecimaldigits, options, nprefix, id])` {#st_asgml-function}

Returns the geometry as GML 2 or, with `version` 3, as GML 3, with at most `maxdecimaldigits` digits after the decimal point, 15 by default. `nprefix` is the namespace prefix, `gml` by default, and `id` a `gml:id` for the root element.

<SqlLogicTest id="reference/sql/functions/geometry/st_asgml" />

`options` is a sum of these numbers:

| Option | Effect |
| :----- | :----- |
| 1 | `srsName` is a URN, such as `urn:ogc:def:crs:EPSG::4326` |
| 2 | GML 3 without `srsDimension` |
| 4 | GML 3 with `LineString` in place of `Curve` |
| 16 | Y before X, for a system whose axes are in that order |
| 32 | Only the bounding box |

#### `ST_AsKML(geom[, maxdecimaldigits, nprefix])` {#st_askml-function}

Returns the geometry as KML. KML has longitudes and latitudes of WGS 84, so the geometry needs an SRID and is transformed.

<SqlLogicTest id="reference/sql/functions/geometry/st_askml" />

#### `ST_AsX3D(geom[, maxdecimaldigits, options])` {#st_asx3d-function}

Returns the geometry as an X3D node, such as a `LineSet` for a line or an `IndexedFaceSet` for polygons. With 1 in `options` Y comes before X, and with 2 the node has geographic coordinates.

<SqlLogicTest id="reference/sql/functions/geometry/st_asx3d" />

#### `ST_AsMARC21(geom[, format])` {#st_asmarc21-function}

Returns the bounding box of a geometry, or of each member of a collection, as the coded coordinates of a [MARC21/XML](https://www.loc.gov/standards/marcxml/) record, the format of library catalogs. The geometry needs an SRID of longitudes and latitudes. `format` gives the form of the numbers, `hdddmmss` by default. `ST_GeomFromMARC21(marcxml)` reads the coordinates of a record as points and rectangles.

<SqlLogicTest id="reference/sql/functions/geometry/st_asmarc21" />

#### `ST_AsTWKB(geom[, prec, prec_z, prec_m, with_sizes, with_boxes])` {#st_astwkb-function}

Returns the geometry in [Tiny Well-Known Binary](https://github.com/TWKB/Specification/blob/master/twkb.md), which is much smaller than WKB: X and Y are rounded to `prec` digits after the decimal point, by default 5 for longitudes and latitudes and 0 otherwise, Z to `prec_z` and M to `prec_m`. `with_sizes` and `with_boxes` add the size and the bounding box. `ST_AsTWKB(geoms, ids, ...)` writes a list of geometries together with a list of numbers. `ST_GeomFromTWKB(twkb)` reads it.

<SqlLogicTest id="reference/sql/functions/geometry/st_astwkb" />

#### `ST_AsEncodedPolyline(line[, precision])` {#st_asencodedpolyline-function}

Returns a line of longitudes and latitudes as an [encoded polyline](https://developers.google.com/maps/documentation/utilities/polylinealgorithm), the format of routing services, with 5 digits after the decimal point or `precision`. `ST_LineFromEncodedPolyline(text[, precision])` reads it.

<SqlLogicTest id="reference/sql/functions/geometry/st_asencodedpolyline" />

#### `ST_GeoHash(geom[, maxchars])` {#st_geohash-function}

Returns the [GeoHash](https://en.wikipedia.org/wiki/Geohash) of a point with a longitude and a latitude, with 20 characters or `maxchars`. For another shape, it is that of the smallest cell that holds all of it. `ST_PointFromGeoHash` returns the center of a cell, `ST_GeomFromGeoHash` the cell as a polygon and `ST_Box2dFromGeoHash` as a `BOX2D`. All three read only the first `precision` characters if it is given.

<SqlLogicTest id="reference/sql/functions/geometry/st_geohash" />

#### `ST_AsLatLonText(point[, format])` {#st_aslatlontext-function}

Returns a point with a longitude and a latitude in degrees, minutes and seconds. In `format`, `D`, `M` and `S` stand for them and `C` for the direction, such as `N`. More letters give more digits, as in `DD` or `S.SSS`, and what is left out goes into the last unit.

<SqlLogicTest id="reference/sql/functions/geometry/st_aslatlontext" />

#### `ST_AsGeobuf(row[, geom_name])` {#st_asgeobuf-function}

As an aggregate, returns the rows of a group as a [Geobuf](https://github.com/mapbox/geobuf) document: the geometry of each row, from the column `geom_name` or the first one, and its other columns as properties. Coordinates have 6 digits after the decimal point.

<SqlLogicTest id="reference/sql/functions/geometry/st_asgeobuf" />

`ST_AsFlatGeobuf(row[, index, geom_name])` returns a [FlatGeobuf](../../../data/formats/flatgeobuf.md) file in the same way, with a spatial index when `index` is `true`.

## Accessing Properties

| Name | Description | Aliases |
| :--- | :---------- | :------ |
| [`ST_GeometryType(geom)`](#st_geometrytype-function) | Returns the type, such as `ST_LineString` | |
| [`GeometryType(geom)`](#st_geometrytype-function) | Returns the type, such as `LINESTRING` | |
| [`ST_Dimension(geom)`](#st_dimension-function) | Returns the topological dimension (0, 1 or 2) | |
| [`ST_Summary(geom)`](#st_summary-function) | Describes the parts of a geometry | |
| [`ST_MemSize(geom)`](#st_summary-function) | Returns the size of a geometry in bytes | |
| [`ST_X(geom)`](#st_x-function) | Returns the X coordinate of a point | |
| [`ST_Y(geom)`](#st_y-function) | Returns the Y coordinate of a point | |
| [`ST_Z(geom)`](#st_z-function) | Returns the Z coordinate of a point | |
| [`ST_M(geom)`](#st_m-function) | Returns the M coordinate of a point | |
| [`ST_XMin(geom)`](#st_xmin-function) | Returns the smallest X of the geometry's extent | |
| [`ST_XMax(geom)`](#st_xmax-function) | Returns the largest X of the geometry's extent | |
| [`ST_YMin(geom)`](#st_ymin-function) | Returns the smallest Y of the geometry's extent | |
| [`ST_YMax(geom)`](#st_ymax-function) | Returns the largest Y of the geometry's extent | |
| [`ST_ZMin(geom)`](#st_zmin-function) | Returns the smallest Z of the geometry's extent | |
| [`ST_ZMax(geom)`](#st_zmax-function) | Returns the largest Z of the geometry's extent | |
| [`ST_MMin(geom)`, `ST_MMax(geom)`](#st_zmax-function) | Returns the smallest and the largest M | |
| [`ST_NPoints(geom)`](#st_npoints-function) | Returns the number of vertices | |
| [`ST_NumPoints(line)`](#st_numpoints-function) | Returns the number of vertices of a line | |
| [`ST_NumGeometries(geom)`](#st_numgeometries-function) | Returns the number of geometries in a collection | |
| [`ST_GeometryN(geom, n)`](#st_geometryn-function) | Returns the nth geometry of a collection | |
| [`ST_IsCollection(geom)`](#st_geometryn-function) | Reports whether a geometry is a collection or a multi-geometry | |
| [`ST_NumInteriorRings(geom)`](#st_numinteriorrings-function) | Returns the number of interior rings of a polygon | `ST_NumInteriorRing` |
| [`ST_NRings(geom)`](#st_numinteriorrings-function) | Returns the number of all rings, the exterior ones included | |
| [`ST_ExteriorRing(geom)`](#st_exteriorring-function) | Returns the exterior ring of a polygon | |
| [`ST_InteriorRingN(geom, n)`](#st_interiorringn-function) | Returns the nth interior ring of a polygon | |
| [`ST_PointN(geom, index)`](#st_pointn-function) | Returns the nth vertex of a line | |
| [`ST_StartPoint(geom)`](#st_startpoint-function) | Returns the first vertex of a geometry | |
| [`ST_EndPoint(geom)`](#st_endpoint-function) | Returns the last vertex of a line | |
| [`ST_Dump(geom)`](#st_dump-function) | Returns the parts of a collection with their paths, as rows | |
| [`ST_DumpPoints(geom)`](#st_dumppoints-function) | Returns the vertices with their paths, as rows | |
| [`ST_DumpSegments(geom)`](#st_dumppoints-function) | Returns the segments with their paths, as rows | |
| [`ST_DumpRings(geom)`](#st_dumprings-function) | Returns the rings of a polygon, as rows | |
| [`ST_CollectionExtract(geom[, type])`](#st_collectionextract-function) | Extracts the elements of one dimension from a collection | |
| [`ST_CollectionHomogenize(geom)`](#st_collectionextract-function) | Returns the simplest form of a collection | |
| [`ST_HasZ(geom)`](#st_hasz-function) | Reports whether the geometry carries Z coordinates | |
| [`ST_HasM(geom)`](#st_hasm-function) | Reports whether the geometry carries M coordinates | |
| [`ST_ZMFlag(geom)`](#st_zmflag-function) | Returns a code for the coordinate dimensions | |
| [`ST_NDims(geom)`](#st_zmflag-function) | Returns the number of coordinates of a vertex: 2, 3 or 4 | `ST_CoordDim` |
| [`ST_IsPolygonCW(geom)`, `ST_IsPolygonCCW(geom)`](#st_ispolygonccw-function) | Reports the direction of the rings | |

The coordinates of a point are also its fields: `(place).x`, `(place).y`, `(place).z` and `(place).m`.

#### `ST_GeometryType(geom)` {#st_geometrytype-function}

Returns the geometry type, such as `ST_Point` or `ST_LineString`.

<SqlLogicTest id="reference/sql/functions/geometry/st_geometrytype" />

`GeometryType(geom)` returns it as WKT spells it, with an `M` at the end when the vertices have an M but no Z:

<SqlLogicTest id="reference/sql/functions/geometry/geometrytype" />

#### `ST_Dimension(geom)` {#st_dimension-function}

Returns the topological dimension: `0` for points, `1` for lines, `2` for areas.

<SqlLogicTest id="reference/sql/functions/geometry/st_dimension" />

#### `ST_Summary(geom)` {#st_summary-function}

Describes the parts of a geometry, as in the example above. In the brackets, `Z` and `M` stand for the axes, `S` for an SRID and `G` for a `GEOGRAPHY`. `ST_MemSize(geom)` returns the size of a value in bytes.

#### `ST_X(geom)` {#st_x-function}

Returns the X coordinate of a point. The example also shows `ST_Y`.

<SqlLogicTest id="reference/sql/functions/geometry/st_x" />

#### `ST_Y(geom)` {#st_y-function}

Returns the Y coordinate of a point. See the `ST_X` example.

#### `ST_Z(geom)` {#st_z-function}

Returns the Z coordinate of a point, or `NULL` when the geometry does not carry Z. The example also shows `ST_M`.

<SqlLogicTest id="reference/sql/functions/geometry/st_z" />

#### `ST_M(geom)` {#st_m-function}

Returns the M coordinate of a point, or `NULL` when the geometry does not carry M. See the `ST_Z` example.

#### `ST_XMin(geom)` {#st_xmin-function}

Returns the smallest X of the geometry's extent, or `NULL` when the geometry has no X that is a number: it is empty, or every X is `nan`. The example shows `ST_XMax`, `ST_YMin` and `ST_YMax` too, which treat `nan` the same way.

<SqlLogicTest id="reference/sql/functions/geometry/st_extremes" />

#### `ST_XMax(geom)` {#st_xmax-function}

Returns the largest X of the geometry's extent. See the `ST_XMin` example.

#### `ST_YMin(geom)` {#st_ymin-function}

Returns the smallest Y of the geometry's extent. See the `ST_XMin` example.

#### `ST_YMax(geom)` {#st_ymax-function}

Returns the largest Y of the geometry's extent. See the `ST_XMin` example.

#### `ST_ZMin(geom)` {#st_zmin-function}

Returns the smallest Z of the geometry's extent, 0 for a geometry without Z and `NULL` for an empty one.

#### `ST_ZMax(geom)` {#st_zmax-function}

Returns the largest Z of the geometry's extent. `ST_MMin` and `ST_MMax` do the same for M. The functions for X, Y and Z take a [box](#boxes) too.

#### `ST_NPoints(geom)` {#st_npoints-function}

Returns the number of vertices in the geometry.

<SqlLogicTest id="reference/sql/functions/geometry/st_npoints" />

#### `ST_NumPoints(line)` {#st_numpoints-function}

Returns the number of vertices of a line, and `NULL` for any other geometry. For those, use `ST_NPoints`.

#### `ST_NumGeometries(geom)` {#st_numgeometries-function}

Returns the number of geometries in a collection. A single geometry counts as one. A geometry that is empty counts as none, also when it is a collection of empty geometries.

<SqlLogicTest id="reference/sql/functions/geometry/st_numgeometries" />

#### `ST_GeometryN(geom, n)` {#st_geometryn-function}

Returns the nth geometry of a collection, counted from 1, or `NULL` when there is none or all of them are empty.

<SqlLogicTest id="reference/sql/functions/geometry/st_geometryn" />

#### `ST_NumInteriorRings(geom)` {#st_numinteriorrings-function}

Returns the number of interior rings (holes) of a polygon. `ST_NRings(geom)` counts the rings of all polygons of a geometry, their exterior rings included.

<SqlLogicTest id="reference/sql/functions/geometry/st_numinteriorrings" />

#### `ST_ExteriorRing(geom)` {#st_exteriorring-function}

Returns the exterior ring (the shell) of a polygon as a line.

<SqlLogicTest id="reference/sql/functions/geometry/st_exteriorring" />

#### `ST_InteriorRingN(geom, n)` {#st_interiorringn-function}

Returns the nth interior ring of a polygon as a line. Rings are numbered from 1.

<SqlLogicTest id="reference/sql/functions/geometry/st_interiorringn" />

#### `ST_PointN(geom, index)` {#st_pointn-function}

Returns the nth vertex of a line. Vertices are numbered from 1, and from the end with negative numbers: -1 is the last one.

<SqlLogicTest id="reference/sql/functions/geometry/st_pointn" />

#### `ST_StartPoint(geom)` {#st_startpoint-function}

Returns the first vertex of a geometry: of a line, of a polygon's exterior ring, or of the first member of a collection. The example also shows `ST_EndPoint`.

<SqlLogicTest id="reference/sql/functions/geometry/st_startpoint" />

#### `ST_EndPoint(geom)` {#st_endpoint-function}

Returns the last vertex of a line, and `NULL` for any other geometry. See the `ST_StartPoint` example.

#### `ST_Dump(geom)` {#st_dump-function}

Returns a row for each part of a collection, down to the innermost ones, with the `path` that locates it and the part as `geom`. A single geometry has an empty path, and a geometry that is empty gives no rows.

<SqlLogicTest id="reference/sql/functions/geometry/st_dump" />

#### `ST_DumpPoints(geom)` {#st_dumppoints-function}

Returns a row for each vertex of a geometry. The last number of `path` is that of the vertex in its line or ring, the ones before it locate the line or ring. `ST_DumpSegments(geom)` returns the segments between the vertices.

<SqlLogicTest id="reference/sql/functions/geometry/st_dumppoints" />

#### `ST_DumpRings(geom)` {#st_dumprings-function}

Returns a row for each ring of a polygon, as a polygon without holes. The exterior ring has the number 0.

<SqlLogicTest id="reference/sql/functions/geometry/st_dumprings" />

#### `ST_CollectionExtract(geom[, type])` {#st_collectionextract-function}

Extracts the elements of one dimension from a collection, as a multi-geometry: `1` for points, `2` for lines, `3` for polygons. Without `type`, the highest dimension present is used. Empty elements are left out of the result.

<SqlLogicTest id="reference/sql/functions/geometry/st_collectionextract" />

`ST_CollectionHomogenize(geom)` returns the simplest form of a collection: members of one type become a multi-geometry, and a single member stands alone.

#### `ST_HasZ(geom)` {#st_hasz-function}

Reports whether the geometry carries Z coordinates. The example shows `ST_HasM` and `ST_ZMFlag` too.

<SqlLogicTest id="reference/sql/functions/geometry/st_haszm" />

#### `ST_HasM(geom)` {#st_hasm-function}

Reports whether the geometry carries M coordinates. See the `ST_HasZ` example.

#### `ST_ZMFlag(geom)` {#st_zmflag-function}

Returns a code for the coordinate dimensions of the geometry: `0` for XY, `1` for XYM, `2` for XYZ, `3` for XYZM. See the `ST_HasZ` example. `ST_NDims(geom)` returns the number of coordinates instead: 2, 3 or 4.

#### `ST_IsPolygonCCW(geom)` {#st_ispolygonccw-function}

Reports whether the exterior rings of all polygons run counter-clockwise and their holes clockwise, `ST_IsPolygonCW(geom)` whether it is the other way round. [`ST_ForcePolygonCCW` and `ST_ForcePolygonCW`](#st_forcepolygonccw-function) turn the rings.

<SqlLogicTest id="reference/sql/functions/geometry/st_ispolygonccw" />

## Boxes

A `BOX2D` is a rectangle along the axes, a `BOX3D` a box with Z too. A geometry casts to both, and a `BOX2D` casts to a geometry: a polygon or, when it has no width or height, a line or a point. `Box3DToBox(box)` returns the `BOX` of PostgreSQL. As text they are written `BOX(1 2,5 4)` and `BOX3D(1 2 3,5 4 9)`.

| Name | Description |
| :--- | :---------- |
| [`Box2D(geom)`, `Box3D(geom)`](#box2d-function) | Returns the bounding box of a geometry |
| [`ST_MakeBox2D(low, high)`, `ST_3DMakeBox(low, high)`](#box2d-function) | Creates a box from two corners |
| [`ST_Extent(geom)`](#st_extent-function) | Aggregate: returns the bounding box of all geometries of a group |
| [`ST_3DExtent(geom)`](#st_extent-function) | Aggregate: returns their bounding box in space |
| [`ST_FindExtent([schema, ]table, column)`, `ST_EstimatedExtent([schema, ]table, column)`](#st_findextent-function) | Returns the bounding box of a column |
| [`ST_Expand(box, distance)`](#st_combinebbox-function) | Grows a box |
| [`ST_CombineBBox(box, geom)`](#st_combinebbox-function) | Grows a box so that it holds a geometry or another box |
| [`ST_BoundingDiagonal(geom)`](#st_combinebbox-function) | Returns the diagonal of the bounding box as a line |
| [`ST_Envelope(geom)`](#st_envelope-function) | Returns the bounding box as a geometry |

#### `Box2D(geom)` {#box2d-function}

Returns the bounding box of a geometry, or `NULL` when it is empty. `Box3D(geom)` returns it in space, with a Z of 0 for a geometry that has none. `ST_XMin`, `ST_XMax` and the like read the sides of a box.

<SqlLogicTest id="reference/sql/functions/geometry/box2d" />

#### `ST_Extent(geom)` {#st_extent-function}

As an aggregate, returns the bounding box of all geometries of a group as a `BOX2D`, or `NULL` when there is none: they are empty, or all their X or all their Y coordinates are `nan`.

<SqlLogicTest id="reference/sql/functions/geometry/st_extent" />

`ST_3DExtent(geom)` returns a `BOX3D`:

<SqlLogicTest id="reference/sql/functions/geometry/st_extent_aggregate" />

#### `ST_FindExtent([schema, ]table, column)` {#st_findextent-function}

Returns the bounding box of all geometries in a column, given by its name as text. `ST_EstimatedExtent([schema, ]table, column)` takes it from the statistics of the column, which is fast for a table of any size. It can be too large after rows were deleted, and it is `NULL` when a coordinate is `nan` or infinite.

<SqlLogicTest id="reference/sql/functions/geometry/st_findextent" />

#### `ST_CombineBBox(box, geom)` {#st_combinebbox-function}

Returns the smallest box around a box and a geometry, or another box. `ST_Expand(box, distance)` grows a box in every direction, or by `dx` and `dy` as in `ST_Expand(box, dx, dy)`, and [`ST_Expand(geom, distance)`](#st_expand-function) the box of a geometry. `ST_BoundingDiagonal(geom)` returns a line from the lowest to the highest corner, with Z and M.

<SqlLogicTest id="reference/sql/functions/geometry/st_expand_box" />

## Measuring Geometries

These functions work in the geometry's own coordinate units. For measurements on the earth, see [Geography Functions](#geography-functions). `ST_Area2D`, `ST_Length2D` and `ST_Perimeter2D` are other names of `ST_Area`, `ST_Length` and `ST_Perimeter`.

| Name | Description |
| :--- | :---------- |
| [`ST_Area(geom)`](#st_area-function) | Returns the area of the geometry |
| [`ST_Length(geom)`](#st_length-function) | Returns the length of the geometry |
| [`ST_Perimeter(geom)`](#st_perimeter-function) | Returns the perimeter of the geometry |
| [`ST_Distance(geom1, geom2)`](#st_distance-function) | Returns the shortest distance between two geometries |
| [`ST_MaxDistance(geom1, geom2)`](#st_maxdistance-function) | Returns the largest distance between two points of them |
| [`ST_HausdorffDistance(geom1, geom2[, densifyfrac])`](#st_hausdorffdistance-function) | Returns how far two shapes are from being the same |
| [`ST_FrechetDistance(geom1, geom2[, densifyfrac])`](#st_hausdorffdistance-function) | Does the same in the order of the vertices |
| [`ST_Azimuth(origin, target)`](#st_azimuth-function) | Returns the bearing from one point to another, in radians |
| [`ST_Angle(point1, point2, point3)`](#st_angle-function) | Returns the angle at the second of three points, or between two lines |
| [`ST_MinimumClearance(geom)`](#st_minimumclearance-function) | Returns how far a vertex can move before the geometry can become invalid |
| [`ST_3DLength(geom)`, `ST_3DPerimeter(geom)`](#st_3ddistance-function) | Returns a length in space, with Z |
| [`ST_3DDistance(geom1, geom2)`, `ST_3DMaxDistance(geom1, geom2)`](#st_3ddistance-function) | Returns a distance in space |
| [`ST_3DClosestPoint(geom1, geom2)`, `ST_3DShortestLine(geom1, geom2)`, `ST_3DLongestLine(geom1, geom2)`](#st_3ddistance-function) | Returns the places that such a distance is measured between |
| [`ST_3DDWithin(geom1, geom2, distance)`, `ST_3DDFullyWithin(geom1, geom2, distance)`, `ST_3DIntersects(geom1, geom2)`](#st_3ddistance-function) | Compares geometries in space |

#### `ST_Area(geom)` {#st_area-function}

Returns the area of the geometry. Points and lines have zero area.

<SqlLogicTest id="reference/sql/functions/geometry/st_area" />

#### `ST_Length(geom)` {#st_length-function}

Returns the length of the geometry. Points and polygons have zero length; for a polygon's outline use `ST_Perimeter`.

<SqlLogicTest id="reference/sql/functions/geometry/st_length" />

#### `ST_Perimeter(geom)` {#st_perimeter-function}

Returns the perimeter of the geometry, the total length of its rings.

<SqlLogicTest id="reference/sql/functions/geometry/st_perimeter" />

#### `ST_Distance(geom1, geom2)` {#st_distance-function}

Returns the shortest distance between two geometries. Geometries that intersect are zero apart. The distance to an empty geometry is `NULL`. The operator `<->` returns the same.

<SqlLogicTest id="reference/sql/functions/geometry/st_distance" />

#### `ST_MaxDistance(geom1, geom2)` {#st_maxdistance-function}

Returns the largest distance between a point of one geometry and a point of the other. `ST_LongestLine(geom1, geom2)` returns the line between the two.

<SqlLogicTest id="reference/sql/functions/geometry/st_maxdistance" />

#### `ST_HausdorffDistance(geom1, geom2[, densifyfrac])` {#st_hausdorffdistance-function}

Returns the largest distance from a vertex of one of two geometries to the other geometry, a measure of how alike they are. `ST_FrechetDistance` walks along both geometries, vertex by vertex, and returns how far apart the two walkers are at most. For both, `densifyfrac` also measures at points between the vertices: with 0.25, at every quarter of an edge. It is at least 0.000001 for `ST_HausdorffDistance` and 0.001 for `ST_FrechetDistance`. See the `ST_MaxDistance` example.

#### `ST_Azimuth(origin, target)` {#st_azimuth-function}

Returns the bearing from the point `origin` to the point `target`, in radians clockwise from north.

<SqlLogicTest id="reference/sql/functions/geometry/st_azimuth" />

#### `ST_Angle(point1, point2, point3)` {#st_angle-function}

Returns the angle at `point2` in radians, clockwise from the direction of `point1` to that of `point3`. With four points it is the angle between the direction from the first to the second and that from the third to the fourth, and with two lines that between the directions from their starts to their ends. [`ST_Project`](#st_project-function) goes the other way, from a direction to a point.

<SqlLogicTest id="reference/sql/functions/geometry/st_angle" />

#### `ST_MinimumClearance(geom)` {#st_minimumclearance-function}

Returns how far a vertex can move at least before the geometry can become invalid. A small number tells that rounding the coordinates is dangerous. `ST_MinimumClearanceLine(geom)` returns the line between the two places that are so close.

<SqlLogicTest id="reference/sql/functions/geometry/st_minimumclearance" />

#### `ST_3DDistance(geom1, geom2)` {#st_3ddistance-function}

The functions whose names start with `ST_3D` measure and compare in space. Polygons are flat areas in it. A geometry without Z is at every height, so its distance to another one is that in the plane.

<SqlLogicTest id="reference/sql/functions/geometry/st_3ddistance" />

## Testing Relationships

| Name | Description | Aliases |
| :--- | :---------- | :------ |
| [`ST_Intersects(geom1, geom2)`](#st_intersects-function) | Returns true if the geometries share any point | |
| [`ST_Disjoint(geom1, geom2)`](#st_disjoint-function) | Returns true if the geometries share no point | |
| [`ST_Contains(geom1, geom2)`](#st_contains-function) | Returns true if the first geometry contains the second | |
| [`ST_Within(geom1, geom2)`](#st_within-function) | Returns true if the first geometry lies within the second | |
| [`ST_Covers(geom1, geom2)`](#st_covers-function) | Like `ST_Contains`, but a boundary point counts as covered | |
| [`ST_CoveredBy(geom1, geom2)`](#st_coveredby-function) | Like `ST_Within`, but a boundary point counts as covered | |
| [`ST_ContainsProperly(geom1, geom2)`](#st_containsproperly-function) | Returns true if the second geometry is in the first's interior | |
| [`ST_WithinProperly(geom1, geom2)`](#st_withinproperly-function) | Returns true if the first geometry is in the second's interior | |
| [`ST_Crosses(geom1, geom2)`](#st_crosses-function) | Returns true if the geometries cross | |
| [`ST_Overlaps(geom1, geom2)`](#st_overlaps-function) | Returns true if the geometries overlap at their own dimension | |
| [`ST_Touches(geom1, geom2)`](#st_touches-function) | Returns true if the geometries meet only at their boundaries | |
| [`ST_Equals(geom1, geom2)`](#st_equals-function) | Returns true if the geometries cover the same space | |
| [`ST_OrderingEquals(geom1, geom2)`](#st_orderingequals-function) | Returns true if the geometries have the same vertices in the same order | |
| [`ST_Relate(geom1, geom2[, pattern])`](#st_relate-function) | Returns or tests the full relation of two geometries | |
| [`ST_DWithin(geom1, geom2, distance)`](#st_dwithin-function) | Returns true if the geometries are within a given distance | |
| [`ST_DFullyWithin(geom1, geom2, distance)`](#st_dfullywithin-function) | Returns true if all of the second geometry is within a given distance | |
| [`ST_PointInsideCircle(point, x, y, radius)`](#st_linecrossingdirection-function) | Returns true if a point lies in a circle | |
| [`ST_LineCrossingDirection(line1, line2)`](#st_linecrossingdirection-function) | Tells how a line crosses another one | |
| [`ST_Intersects_Extent(geom1, geom2)`](#st_intersects_extent-function) | Returns true if the geometries bounding boxes intersect | |
| [`ST_IsValid(geom[, flags])`](#st_isvalid-function) | Reports whether the geometry is valid | |
| [`ST_IsValidReason(geom[, flags])`](#st_isvalidreason-function) | Tells why and where a geometry is not valid | |
| [`ST_IsValidDetail(geom[, flags])`](#st_isvaliddetail-function) | Returns the reason and the place as separate fields | |
| [`ST_IsEmpty(geom)`](#st_isempty-function) | Reports whether the geometry holds no points | |
| [`ST_IsClosed(geom)`](#st_isclosed-function) | Reports whether a line starts and ends at the same point | |
| [`ST_IsRing(geom)`](#st_isring-function) | Reports whether a line is closed and simple | |
| [`ST_IsSimple(geom)`](#st_issimple-function) | Reports whether a geometry has no self-intersections | |

#### `ST_Intersects(geom1, geom2)` {#st_intersects-function}

Returns true if the geometries share any point.

<SqlLogicTest id="reference/sql/functions/geometry/st_intersects" />

#### `ST_Disjoint(geom1, geom2)` {#st_disjoint-function}

Returns true if the geometries share no point. The exact inverse of `ST_Intersects`.

<SqlLogicTest id="reference/sql/functions/geometry/st_disjoint" />

#### `ST_Contains(geom1, geom2)` {#st_contains-function}

Returns true if the first geometry contains the second. The example also shows `ST_Within`.

<SqlLogicTest id="reference/sql/functions/geometry/st_contains" />

#### `ST_Within(geom1, geom2)` {#st_within-function}

Returns true if the first geometry lies within the second. It is `ST_Contains` with the arguments swapped. See the `ST_Contains` example.

#### `ST_Covers(geom1, geom2)` {#st_covers-function}

Like `ST_Contains`, except that a point lying on the boundary counts as covered. The example shows the one case where the two disagree: the polygon's own corner.

<SqlLogicTest id="reference/sql/functions/geometry/st_covers" />

#### `ST_CoveredBy(geom1, geom2)` {#st_coveredby-function}

Returns true if every point of the first geometry lies in the second, boundary included. It is `ST_Covers` with the arguments swapped.

#### `ST_ContainsProperly(geom1, geom2)` {#st_containsproperly-function}

Returns true if the second geometry lies in the interior of the first, touching neither its boundary nor its exterior.

<SqlLogicTest id="reference/sql/functions/geometry/st_containsproperly" />

#### `ST_WithinProperly(geom1, geom2)` {#st_withinproperly-function}

Returns true if the first geometry lies in the interior of the second. It is `ST_ContainsProperly` with the arguments swapped.

#### `ST_Crosses(geom1, geom2)` {#st_crosses-function}

Returns true if the geometries cross, meaning they share some but not all interior points and the shared part has a lower dimension than at least one of them.

<SqlLogicTest id="reference/sql/functions/geometry/st_crosses" />

#### `ST_Overlaps(geom1, geom2)` {#st_overlaps-function}

Returns true if the geometries have the same dimension and share some, but not all, of their interiors.

<SqlLogicTest id="reference/sql/functions/geometry/st_overlaps" />

#### `ST_Touches(geom1, geom2)` {#st_touches-function}

Returns true if the geometries meet only at their boundaries, with no shared interior.

<SqlLogicTest id="reference/sql/functions/geometry/st_touches" />

#### `ST_Equals(geom1, geom2)` {#st_equals-function}

Returns true if the geometries cover the same space, regardless of vertex order or representation.

<SqlLogicTest id="reference/sql/functions/geometry/st_equals" />

#### `ST_OrderingEquals(geom1, geom2)` {#st_orderingequals-function}

Returns true if the geometries have the same type and the same vertices in the same order, as the `=` operator does. [`ST_Equals`](#st_equals-function) compares only which points they cover.

<SqlLogicTest id="reference/sql/functions/geometry/st_orderingequals" />

#### `ST_Relate(geom1, geom2)` {#st_relate-function}

Returns the relation of two geometries as a [DE-9IM](https://en.wikipedia.org/wiki/DE-9IM) matrix: nine characters for what the interior, the boundary and the exterior of the first one share with those of the second, `0` for points, `1` for lines, `2` for areas and `F` for nothing.

`ST_Relate(geom1, geom2, pattern)` tests the matrix, for relations that no other function has. In the pattern, `T` stands for anything shared, `F` for nothing and `*` for either. `ST_RelateMatch(matrix, pattern)` does the same for a matrix computed before.

<SqlLogicTest id="reference/sql/functions/geometry/st_relate" />

A number as the third argument tells which ends of lines are their boundary: those where an odd number of the lines of a geometry end (1, the default), all of them (2), those where several lines end (3) or those where only one does (4).

#### `ST_DWithin(geom1, geom2, distance)` {#st_dwithin-function}

Returns true if the geometries are within `distance` of one another. In a `WHERE` and in the `ON` of a join, comparing [`ST_Distance`](#st_distance-function) with a constant, as in `ST_Distance(geom1, geom2) < 5`, is just as fast.

<SqlLogicTest id="reference/sql/functions/geometry/st_dwithin" />

#### `ST_DFullyWithin(geom1, geom2, distance)` {#st_dfullywithin-function}

Returns true if every point of the second geometry is within `distance` of the first one.

<SqlLogicTest id="reference/sql/functions/geometry/st_dfullywithin" />

#### `ST_LineCrossingDirection(line1, line2)` {#st_linecrossingdirection-function}

Tells how `line2` crosses `line1`, seen along `line1`: 0 for not at all, -1 and 1 for once to the left or right, -2 and 2 for several times and ending on the left or right, -3 and 3 for several times and ending on the side where it began, after a first crossing to the left or right. `ST_PointInsideCircle(point, x, y, radius)` returns true if a point is less than `radius` from the center `x`, `y`.

<SqlLogicTest id="reference/sql/functions/geometry/st_linecrossingdirection" />

#### `ST_Intersects_Extent(geom1, geom2)` {#st_intersects_extent-function}

Returns true if the geometries bounding boxes intersect. The `&&` operator compares the bounding boxes too, but takes geometries of different [coordinate reference systems](../types/geometry.md#coordinate-reference-systems). A `nan` coordinate leaves that axis of the box unbounded, so `'POINT(nan 5)'::GEOMETRY && 'POINT(100 5)'::GEOMETRY` is true, while [`ST_Extent`](#st_extent-function) leaves the `nan` out.

<SqlLogicTest id="reference/sql/functions/geometry/st_intersects_extent" />

#### `ST_IsValid(geom[, flags])` {#st_isvalid-function}

Reports whether the geometry is valid. Points are always valid unless a coordinate is `nan` or infinite, and a line is valid when it has two different vertices. A polygon is valid when:

-   its rings are closed and have at least three different vertices;
-   no ring crosses itself or another ring, and two rings meet at points only, never along an edge;
-   its holes lie inside the outer ring and not inside each other;
-   its interior is in one piece.

The polygons of a `MULTIPOLYGON` may also not overlap, nor share an edge. An empty geometry is valid.

With `flags` 1, a ring that touches itself at a point may enclose a hole that way.

The example also shows `ST_IsEmpty`.

<SqlLogicTest id="reference/sql/functions/geometry/st_isvalid" />

#### `ST_IsValidReason(geom[, flags])` {#st_isvalidreason-function}

Tells why a geometry is not valid and, in brackets, where. A valid one gives `Valid Geometry`. `flags` is that of `ST_IsValid`.

<SqlLogicTest id="reference/sql/functions/geometry/st_isvalidreason" />

#### `ST_IsValidDetail(geom[, flags])` {#st_isvaliddetail-function}

Returns what `ST_IsValidReason` does as a `STRUCT` with the fields `valid`, `reason` and `location`, the last one a point. `reason` and `location` of a valid geometry are `NULL`.

<SqlLogicTest id="reference/sql/functions/geometry/st_isvaliddetail" />

#### `ST_IsEmpty(geom)` {#st_isempty-function}

Reports whether the geometry holds no points. See the `ST_IsValid` example.

#### `ST_IsClosed(geom)` {#st_isclosed-function}

Reports whether a line starts and ends at the same point, in X, Y and Z; M doesn't count. A point is closed, a polygon or a collection when all its rings or members are, and an empty geometry isn't. The example shows `ST_IsRing` and `ST_IsSimple` too.

<SqlLogicTest id="reference/sql/functions/geometry/st_isclosed" />

#### `ST_IsRing(geom)` {#st_isring-function}

Reports whether a line is closed and simple. Anything but a line is an error. See the `ST_IsClosed` example.

#### `ST_IsSimple(geom)` {#st_issimple-function}

Reports whether a geometry doesn't pass a point twice: a line may touch itself, or another line of the same geometry, only with its ends, and a `MULTIPOINT` has no point twice. See the `ST_IsClosed` example.

### Joins on Shapes {#joins-on-shapes}

A join on a condition between shapes tests only the pairs of rows whose shapes are near each other, so joining two large tables takes seconds, not hours. It shows as a `SPATIAL_JOIN` in the [query plan](../../../analytics/performance/query-plans.md#notation-in-query-plans). One of the conditions, joined by `AND`, has to compare a shape of one table with a shape of the other by:

-   `ST_Intersects`, `NOT ST_Disjoint`, `ST_Contains`, `ST_Within`, `ST_Covers`, `ST_CoveredBy`, `ST_ContainsProperly`, `ST_WithinProperly`, `ST_Crosses`, `ST_Overlaps`, `ST_Touches`, `ST_Equals`, `ST_OrderingEquals` or `ST_3DIntersects`;
-   `&&`, `~`, `@`, `~=` or one of these operators for more dimensions, such as `&&&`;
-   `ST_Relate` with a constant pattern that needs the geometries to share something;
-   `ST_DWithin`, `ST_DFullyWithin`, `ST_3DDWithin` or `ST_3DDFullyWithin`;
-   `<`, `<=`, `=` or `BETWEEN` on a distance: `ST_Distance`, `<->`, `ST_DistanceSphere`, `ST_DistanceSpheroid`, `ST_MaxDistance`, `ST_3DDistance`, `ST_3DMaxDistance`, `ST_HausdorffDistance`, `ST_FrechetDistance`, `<#>` or `<<->>`.

A distance may be a constant, a parameter, an expression over the columns of one of the tables, or the sum of one such expression for each table, as in `ST_DWithin(a.geom, b.geom, a.radius + b.radius)`. The shapes may be columns or expressions, and [`GEOGRAPHY`](#geography-functions) values work too. All types of join and any further conditions are supported. If one of these is an equality of columns that leaves few pairs, the join looks for equal values first, as a `HASH_JOIN`.

`EXISTS` and `NOT EXISTS` with a subquery on such a condition join in the same way.

An `OR` works too when each of its parts has such a condition on the same two shapes, as in `ST_Intersects(a.geom, b.geom) OR ST_DWithin(a.geom, b.geom, 5)`, and none of their distances depends on a column. Any other `OR` makes the join test every pair of rows, and a `UNION` of two joins is faster.

<SqlLogicTest id="reference/sql/functions/geometry/joins_on_shapes" />

#### Nearest rows for every row {#nearest-rows-for-every-row}

A `LATERAL` subquery that sorts by `<->` or `ST_Distance` finds the nearest rows of one table for each row of another, without comparing all pairs:

<SqlLogicTest id="reference/sql/functions/geometry/nearest_join" />

`row_number()` and `rank()` in a window ordered by the distance, `DISTINCT ON`, `min` of the distance and `arg_min` by it work in the same way. The subquery may have further conditions and sort keys, and needs no index. The table that is searched is held in memory. The query plan shows a `SPATIAL_JOIN` with a condition such as `nearest 1 by`.

## Deriving New Geometries

| Name | Description |
| :--- | :---------- |
| [`ST_Intersection(geom1, geom2[, gridsize])`](#st_intersection-function) | Returns the part shared by both geometries |
| [`ST_Intersection(geom)`](#st_intersection-aggregate) | Aggregate: returns the part shared by all geometries of a group |
| [`ST_Union(geom1, geom2[, gridsize])`](#st_union-function) | Returns the combination of both geometries |
| [`ST_Union(geom[, gridsize])`](#st_union-aggregate) | Aggregate: returns the combination of all geometries of a group |
| [`ST_UnaryUnion(geom[, gridsize])`](#st_unaryunion-function) | Merges the parts of one geometry |
| [`ST_Difference(geom1, geom2[, gridsize])`](#st_difference-function) | Returns the part of the first geometry not in the second |
| [`ST_SymDifference(geom1, geom2[, gridsize])`](#st_symdifference-function) | Returns the parts belonging to exactly one of the geometries |
| [`ST_Buffer(geom, radius[, options])`](#st_buffer-function) | Returns the area within a given distance of the geometry |
| [`ST_OffsetCurve(line, distance[, params])`](#st_offsetcurve-function) | Returns a line beside a line |
| [`ST_ConvexHull(geom)`](#st_convexhull-function) | Returns the smallest convex geometry enclosing the input |
| [`ST_ConcaveHull(geom, fraction[, allow_holes])`](#st_concavehull-function) | Returns a polygon that fits closer around the input |
| [`ST_OrientedEnvelope(geom)`](#st_orientedenvelope-function) | Returns the smallest rectangle around the input, turned as needed |
| [`ST_MinimumBoundingCircle(geom[, segments])`, `ST_MinimumBoundingRadius(geom)`](#st_minimumboundingcircle-function) | Returns the smallest circle around the input |
| [`ST_MaximumInscribedCircle(geom)`, `ST_LargestEmptyCircle(geom[, tolerance, boundary])`](#st_maximuminscribedcircle-function) | Returns the largest circle inside of polygons or between shapes |
| [`ST_DelaunayTriangles(geom[, tolerance, flags])`](#st_delaunaytriangles-function) | Connects points to triangles |
| [`ST_TriangulatePolygon(geom)`](#st_delaunaytriangles-function) | Splits polygons into triangles |
| [`ST_VoronoiPolygons(geom[, tolerance, extend_to])`, `ST_VoronoiLines`](#st_voronoipolygons-function) | Returns the area nearest to each point |
| [`ST_Simplify(geom, tolerance[, preservecollapsed])`](#st_simplify-function) | Removes vertices that fall within a tolerance |
| [`ST_SimplifyPreserveTopology(geom, tolerance)`](#st_simplifypreservetopology-function) | Removes vertices and keeps a valid geometry valid |
| [`ST_SimplifyVW(geom, tolerance)`, `ST_SetEffectiveArea(geom[, threshold, set_area])`](#st_simplifyvw-function) | Removes vertices by the area they add |
| [`ST_SimplifyPolygonHull(geom, vertex_fraction[, is_outer])`](#st_simplifypolygonhull-function) | Simplifies polygons outwards or inwards |
| [`ST_ChaikinSmoothing(geom[, iterations, preserve_end_points])`](#st_chaikinsmoothing-function) | Rounds corners |
| [`ST_Centroid(geom)`](#st_centroid-function) | Returns the centre of mass of the geometry |
| [`ST_GeometricMedian(points)`](#st_geometricmedian-function) | Returns the point with the smallest sum of distances to points |
| [`ST_Envelope(geom)`](#st_envelope-function) | Returns the bounding box as a polygon |
| [`ST_Boundary(geom)`](#st_boundary-function) | Returns the boundary of the geometry |
| [`ST_PointOnSurface(geom)`](#st_pointonsurface-function) | Returns a point guaranteed to lie on the geometry |
| [`ST_Project(point, distance, azimuth)`](#st_project-function) | Returns the point at a distance in a direction |
| [`ST_ClosestPoint(geom1, geom2)`](#st_closestpoint-function) | Returns the point of the first geometry closest to the second |
| [`ST_ShortestLine(geom1, geom2)`](#st_shortestline-function) | Returns the shortest line between two geometries |
| [`ST_LongestLine(geom1, geom2)`](#st_maxdistance-function) | Returns the longest line between two geometries |

`ST_Intersection`, `ST_Union`, `ST_UnaryUnion`, `ST_Difference` and `ST_SymDifference` have these rules in common:

-   They take geometries of every type, `GEOMETRYCOLLECTION` included. A result with parts of several kinds, such as a point and a polygon, is a `GEOMETRYCOLLECTION`.
-   Lines are split where they cross each other.
-   Z coordinates are kept. Where two edges cross, the new vertex gets the average of the heights both edges have there, and a vertex of a geometry without Z takes its height from the vertices of the other one. M coordinates are dropped.
-   `gridsize` rounds the vertices of the result to multiples of that size. What is narrower than the grid collapses and is dropped. Without it, vertices are as exact as a `DOUBLE`.
-   A polygon that [`ST_IsValid`](#st_isvalid-function) rejects has no clear inside, so it can end in an error, which says where its boundary crosses itself. [`ST_MakeValid`](#st_makevalid-function) repairs it. A `nan` or infinite coordinate is an error too.

#### `ST_Intersection(geom1, geom2[, gridsize])` {#st_intersection-function}

Returns the part shared by both geometries.

<SqlLogicTest id="reference/sql/functions/geometry/st_intersection" />

#### `ST_Intersection(geom)` {#st_intersection-aggregate}

As an aggregate, returns the part that all geometries of a group share. `NULL`s are skipped.

<SqlLogicTest id="reference/sql/functions/geometry/st_intersection_aggregate" />

#### `ST_Union(geom1, geom2[, gridsize])` {#st_union-function}

Returns the combination of both geometries. Polygons that overlap or share an edge become one, without the border between them.

<SqlLogicTest id="reference/sql/functions/geometry/st_union" />

With a `gridsize`, small gaps and overlaps along a shared border disappear:

<SqlLogicTest id="reference/sql/functions/geometry/st_union_gridsize" />

#### `ST_Union(geom[, gridsize])` {#st_union-aggregate}

As an aggregate, returns the combination of all geometries of a group, such as the area of a district from its parcels. `NULL`s are skipped. The order of the parts and vertices can vary: compare shapes with [`ST_Equals`](#st_equals-function). `ST_Union(geoms)` does the same for a list, and `ST_MemUnion` is another name for the aggregate. [`ST_Collect`](#st_collect-function) only puts the geometries together, which is faster.

<SqlLogicTest id="reference/sql/functions/geometry/st_union_aggregate" />

#### `ST_UnaryUnion(geom[, gridsize])` {#st_unaryunion-function}

Merges the parts of one geometry as `ST_Union` merges several: overlapping polygons become one, lines are split where they cross, and repeated points are dropped.

<SqlLogicTest id="reference/sql/functions/geometry/st_unaryunion" />

#### `ST_Difference(geom1, geom2[, gridsize])` {#st_difference-function}

Returns the part of the first geometry that is not in the second.

<SqlLogicTest id="reference/sql/functions/geometry/st_difference" />

#### `ST_SymDifference(geom1, geom2[, gridsize])` {#st_symdifference-function}

Returns the parts that belong to exactly one of the geometries. Alias: `ST_SymmetricDifference`.

<SqlLogicTest id="reference/sql/functions/geometry/st_symdifference" />

#### `ST_Buffer(geom, radius[, options])` {#st_buffer-function}

Returns the area within `radius` of the geometry. A negative radius shrinks a polygon, and leaves nothing of a point or a line. Curves are drawn with straight segments. A number as the third argument sets how many of them make a quarter of a circle, 8 by default:

<SqlLogicTest id="reference/sql/functions/geometry/st_buffer" />

A string sets several options, as `name=value` pairs separated by spaces:

| Option | Values | Default |
| :----- | :----- | :------ |
| `quad_segs` | Segments of a quarter of a circle, at most 15000 | `8` |
| `endcap` | How a line ends: `round`, `flat` (or `butt`) at its last vertex, or `square`, a radius after it | `round` |
| `join` | The corners: `round`, `mitre` (or `miter`), which extends both sides until they meet, or `bevel`, which cuts the corner off | `round` |
| `mitre_limit` | How far a `mitre` corner may reach, in multiples of the radius, before it is cut off | `5` |
| `side` | `left` or `right` for only one side of a line, `both` for both. The area on one side ends where the line itself is in its way. Points and polygons ignore it | `both` |

<SqlLogicTest id="reference/sql/functions/geometry/st_buffer_options" />

The result has no Z or M coordinates.

#### `ST_OffsetCurve(line, distance[, params])` {#st_offsetcurve-function}

Returns the line at `distance` from a line: on its left for a positive distance, on its right for a negative one. Where the line has no room for it, as in a narrow bend, the result has gaps or is empty. `params` takes `quad_segs`, `join` and `mitre_limit` as [`ST_Buffer`](#st_buffer-function) does. Anything but lines is an error.

<SqlLogicTest id="reference/sql/functions/geometry/st_offsetcurve" />

#### `ST_ConvexHull(geom)` {#st_convexhull-function}

Returns the smallest convex geometry that encloses the input. The hull of points in a row is a line, and that of one point the point.

<SqlLogicTest id="reference/sql/functions/geometry/st_convexhull" />

#### `ST_ConcaveHull(geom, fraction[, allow_holes])` {#st_concavehull-function}

Returns a polygon around a geometry that may have bays. `fraction` runs from 0, the closest fit, to 1, the convex hull. With `allow_holes`, it may have holes too.

<SqlLogicTest id="reference/sql/functions/geometry/st_concavehull" />

#### `ST_OrientedEnvelope(geom)` {#st_orientedenvelope-function}

Returns the smallest rectangle around a geometry, turned in whatever direction it takes. [`ST_Envelope`](#st_envelope-function) is along the axes.

<SqlLogicTest id="reference/sql/functions/geometry/st_orientedenvelope" />

#### `ST_MinimumBoundingCircle(geom[, segments])` {#st_minimumboundingcircle-function}

Returns the smallest circle around a geometry as a polygon, with 48 segments for a quarter of the circle or `segments`. `ST_MinimumBoundingRadius(geom)` returns the circle itself, as a `STRUCT` with the fields `center` and `radius`.

<SqlLogicTest id="reference/sql/functions/geometry/st_minimumboundingcircle" />

#### `ST_MaximumInscribedCircle(geom)` {#st_maximuminscribedcircle-function}

Returns the largest circle inside of polygons, as a `STRUCT` with the fields `center`, `nearest`, a point where it touches the boundary, and `radius`. Its center is a good place for a label. `ST_LargestEmptyCircle(geom[, tolerance, boundary])` returns the largest circle between shapes, with its center in `boundary`, by default their convex hull.

<SqlLogicTest id="reference/sql/functions/geometry/st_maximuminscribedcircle" />

#### `ST_DelaunayTriangles(geom[, tolerance, flags])` {#st_delaunaytriangles-function}

Connects the vertices of a geometry to triangles, none of which has another vertex in its circumcircle. The result is a `GEOMETRYCOLLECTION` of polygons, or a `MULTILINESTRING` of the edges with 1 as `flags`. A vertex closer than `tolerance` to another one is left out.

<SqlLogicTest id="reference/sql/functions/geometry/st_delaunaytriangles" />

`ST_TriangulatePolygon(geom)` splits polygons into triangles between their own vertices, which together cover the same area:

<SqlLogicTest id="reference/sql/functions/geometry/st_triangulatepolygon" />

#### `ST_VoronoiPolygons(geom[, tolerance, extend_to])` {#st_voronoipolygons-function}

Returns a polygon for each vertex of a geometry, in the order of the vertices, with all places that are nearer to it than to the others. The polygons end at a box around the geometry, which `extend_to` can make larger. `ST_VoronoiLines` returns the borders between them.

<SqlLogicTest id="reference/sql/functions/geometry/st_voronoipolygons" />

#### `ST_Simplify(geom, tolerance[, preservecollapsed])` {#st_simplify-function}

Removes the vertices that lie within `tolerance` of the line without them, using the Douglas-Peucker algorithm. Lines and rings that become too short to be one are dropped, and a geometry of which nothing is left gives `NULL`; with `preservecollapsed`, they keep their smallest form instead. Every line and ring is simplified by itself, so the result may cross itself, and borders that two polygons share may come apart. [`ST_SimplifyPreserveTopology`](#st_simplifypreservetopology-function) avoids the first.

<SqlLogicTest id="reference/sql/functions/geometry/st_simplify" />

#### `ST_SimplifyPreserveTopology(geom, tolerance)` {#st_simplifypreservetopology-function}

Removes vertices as `ST_Simplify` does, but none whose removal would make the lines and rings of the geometry cross each other, change sides or collapse. A valid geometry stays valid.

<SqlLogicTest id="reference/sql/functions/geometry/st_simplifypreservetopology" />

#### `ST_SimplifyVW(geom, tolerance)` {#st_simplifyvw-function}

Removes vertices as long as the triangle of a vertex with its two neighbours is smaller than `tolerance`, the smallest first, using the Visvalingam-Whyatt algorithm. `ST_SetEffectiveArea(geom[, threshold, set_area])` writes the area at which each vertex goes into its M, so that a client can simplify by itself.

<SqlLogicTest id="reference/sql/functions/geometry/st_simplifyvw" />

#### `ST_SimplifyPolygonHull(geom, vertex_fraction[, is_outer])` {#st_simplifypolygonhull-function}

Removes vertices of polygons until about `vertex_fraction` of them are left, without cutting anything off, or without adding anything when `is_outer` is `false`.

<SqlLogicTest id="reference/sql/functions/geometry/st_simplifypolygonhull" />

#### `ST_ChaikinSmoothing(geom[, iterations, preserve_end_points])` {#st_chaikinsmoothing-function}

Rounds the corners of lines and polygons by cutting each one off, once per iteration, at most 5 times. Lines keep their ends, and polygons keep their first vertex when `preserve_end_points` is `true`.

<SqlLogicTest id="reference/sql/functions/geometry/st_chaikinsmoothing" />

#### `ST_Centroid(geom)` {#st_centroid-function}

Returns the centre of mass of the geometry, which is not necessarily on the geometry itself. For a point that is, use `ST_PointOnSurface`. A geometry without area is weighed by the length of its lines and rings, and one without length by its points: the centroid of `LINESTRING(3 3, 3 3)` is `POINT (3 3)`.

<SqlLogicTest id="reference/sql/functions/geometry/st_centroid" />

#### `ST_GeometricMedian(points)` {#st_geometricmedian-function}

Returns the point with the smallest sum of distances to the points of a `MULTIPOINT`, weighted by their M. Points far away pull it less than the centroid.

<SqlLogicTest id="reference/sql/functions/geometry/st_geometricmedian" />

#### `ST_Envelope(geom)` {#st_envelope-function}

Returns the bounding box of the geometry as a polygon, without Z and M. `ST_Extent` returns the same bounds as a box value instead.

<SqlLogicTest id="reference/sql/functions/geometry/st_envelope" />

#### `ST_Boundary(geom)` {#st_boundary-function}

Returns the boundary of the geometry: the rings of a polygon, the endpoints of a line. A point, a closed line and an empty geometry have none, so the result is empty. The boundary of a `GEOMETRYCOLLECTION` is that of each of its elements.

<SqlLogicTest id="reference/sql/functions/geometry/st_boundary" />

#### `ST_PointOnSurface(geom)` {#st_pointonsurface-function}

Returns a point guaranteed to lie on the geometry, the same point PostGIS returns: for polygons, the middle of the widest stretch of a horizontal line across them; for lines, the vertex nearest their centroid, preferring vertices other than endpoints; for points, the point nearest their centroid. The point of a line has its Z coordinate, the one in a polygon has none.

<SqlLogicTest id="reference/sql/functions/geometry/st_pointonsurface" />

#### `ST_Project(point, distance, azimuth)` {#st_project-function}

Returns the point at `distance` from another one, in the direction `azimuth`, in radians clockwise from north. `ST_Project(point1, point2, distance)` goes that far beyond `point2`, coming from `point1`. See the [`ST_Angle`](#st_angle-function) example.

#### `ST_ClosestPoint(geom1, geom2)` {#st_closestpoint-function}

Returns the point of the first geometry that lies closest to the second, or `NULL` when either is empty.

<SqlLogicTest id="reference/sql/functions/geometry/st_closestpoint" />

#### `ST_ShortestLine(geom1, geom2)` {#st_shortestline-function}

Returns the shortest line between two geometries, or `NULL` when either is empty.

<SqlLogicTest id="reference/sql/functions/geometry/st_shortestline" />

## Editing Geometries

| Name | Description | Aliases |
| :--- | :---------- | :------ |
| [`ST_Affine(geom, a, b, d, e, xoff, yoff)`](#st_affine-function) | Applies a two dimensional affine transformation to every vertex | |
| [`ST_Affine(geom, a, b, c, d, e, f, g, h, i, xoff, yoff, zoff)`](#st_affine-3d-function) | Applies a three dimensional affine transformation to every vertex | |
| [`ST_Translate(geom, dx, dy[, dz])`](#st_translate-function) | Moves the geometry by an offset | |
| [`ST_Scale(geom, xs, ys[, zs])`](#st_scale-function) | Scales the geometry by a factor per axis | |
| [`ST_TransScale(geom, dx, dy, xs, ys)`](#st_transscale-function) | Moves and then scales the geometry | |
| [`ST_RotateZ(geom, radians)`](#st_rotatez-function) | Rotates the geometry around the Z axis | `ST_Rotate` |
| [`ST_RotateX(geom, radians)`](#st_rotatex-function) | Rotates the geometry around the X axis | |
| [`ST_RotateY(geom, radians)`](#st_rotatey-function) | Rotates the geometry around the Y axis | |
| [`ST_Expand(geom, distance)`](#st_expand-function) | Returns the bounding box grown by a distance | |
| [`ST_Reverse(geom)`](#st_reverse-function) | Reverses the vertex order | |
| [`ST_ForcePolygonCW(geom)`, `ST_ForcePolygonCCW(geom)`](#st_forcepolygonccw-function) | Turns the rings of polygons | `ST_ForceRHR` |
| [`ST_Normalize(geom)`](#st_normalize-function) | Rewrites the geometry into a canonical form | |
| [`ST_FlipCoordinates(geom)`](#st_flipcoordinates-function) | Swaps the X and Y of every vertex | |
| [`ST_SwapOrdinates(geom, ordinates)`](#st_force3d-function) | Swaps two coordinates of every vertex | |
| [`ST_Force2D(geom)`](#st_force2d-function) | Drops the Z and M dimensions | |
| [`ST_Force3D(geom[, z])`, `ST_Force3DM(geom[, m])`, `ST_Force4D(geom[, z, m])`](#st_force3d-function) | Adds Z, M or both | `ST_Force3DZ` |
| [`ST_ForceCollection(geom)`](#st_force3d-function) | Turns a geometry into a `GEOMETRYCOLLECTION` | |
| [`ST_RemoveRepeatedPoints(geom[, tolerance])`](#st_removerepeatedpoints-function) | Removes consecutive duplicate vertices, and every repeated point of a `MULTIPOINT` | |
| [`ST_AddPoint(line, point[, position])`, `ST_SetPoint(line, position, point)`, `ST_RemovePoint(line, position)`](#st_addpoint-function) | Adds, replaces or removes a vertex of a line | |
| [`ST_Scroll(line, point)`](#st_scroll-function) | Makes a closed line start at another vertex | |
| [`ST_LineExtend(line, forward[, backward])`](#st_scroll-function) | Makes a line longer | |
| [`ST_SnapToGrid(geom, size)`](#st_snaptogrid-function) | Rounds the coordinates to a grid | |
| [`ST_QuantizeCoordinates(geom, prec_x[, prec_y, prec_z, prec_m])`](#st_snaptogrid-function) | Clears the digits of coordinates that don't matter | |
| [`ST_Segmentize(geom, max_length)`](#st_segmentize-function) | Adds vertices, so that no segment is longer than a length | |
| [`ST_FilterByM(geom, min[, max, return_m])`](#st_filterbym-function) | Keeps the vertices whose M is in a range | |
| [`ST_RemoveSmallParts(geom, min_x, min_y)`](#st_filterbym-function) | Removes small lines, polygons and holes | |
| [`ST_RemoveIrrelevantPointsForView(geom, bounds[, cartesian_hint])`](#st_filterbym-function) | Removes vertices that don't matter in a view | |
| [`ST_ShiftLongitude(geom)`](#st_shiftlongitude-function) | Moves longitudes from -180 to 180 into 0 to 360, and back | |
| [`ST_WrapX(geom, wrap, move)`](#st_shiftlongitude-function) | Splits a geometry at an X and moves one side | |

#### `ST_Affine(geom, a, b, d, e, xoff, yoff)` {#st_affine-function}

Applies an affine transformation to every vertex, mapping it to `(a*x + b*y + xoff, d*x + e*y + yoff)`.

<SqlLogicTest id="reference/sql/functions/geometry/st_affine" />

#### `ST_Affine(geom, a, b, c, d, e, f, g, h, i, xoff, yoff, zoff)` {#st_affine-3d-function}

Applies an affine transformation in three dimensions, mapping every vertex to `(a*x + b*y + c*z + xoff, d*x + e*y + f*z + yoff, g*x + h*y + i*z + zoff)`.

#### `ST_Translate(geom, dx, dy[, dz])` {#st_translate-function}

Moves every vertex by `dx` along X, `dy` along Y and, when given, `dz` along Z. Without `dz` the Z coordinates are left as they are.

<SqlLogicTest id="reference/sql/functions/geometry/st_translate" />

#### `ST_Scale(geom, xs, ys[, zs])` {#st_scale-function}

Multiplies the coordinates of every vertex by `xs`, `ys` and, when given, `zs`.

<SqlLogicTest id="reference/sql/functions/geometry/st_scale" />

#### `ST_TransScale(geom, dx, dy, xs, ys)` {#st_transscale-function}

Moves every vertex by `dx` and `dy`, then scales it by `xs` and `ys`.

<SqlLogicTest id="reference/sql/functions/geometry/st_transscale" />

#### `ST_RotateZ(geom, radians)` {#st_rotatez-function}

Rotates the geometry counterclockwise around the Z axis, which is the plain rotation of a two dimensional geometry about the origin. Alias: `ST_Rotate`, which also takes another center: `ST_Rotate(geom, radians, x, y)` or `ST_Rotate(geom, radians, point)`.

<SqlLogicTest id="reference/sql/functions/geometry/st_rotate" />

#### `ST_RotateX(geom, radians)` {#st_rotatex-function}

Rotates the geometry around the X axis. The example shows all three axes.

<SqlLogicTest id="reference/sql/functions/geometry/st_rotate_axes" />

#### `ST_RotateY(geom, radians)` {#st_rotatey-function}

Rotates the geometry around the Y axis. See the `ST_RotateX` example.

#### `ST_Expand(geom, distance)` {#st_expand-function}

Returns the bounding box of the geometry grown by `distance` in every direction, Z and M included. An empty geometry is returned as it is.

<SqlLogicTest id="reference/sql/functions/geometry/st_expand" />

#### `ST_Reverse(geom)` {#st_reverse-function}

Reverses the vertex order of the geometry.

<SqlLogicTest id="reference/sql/functions/geometry/st_reverse" />

#### `ST_ForcePolygonCCW(geom)` {#st_forcepolygonccw-function}

Makes the exterior rings of all polygons run counter-clockwise and their holes clockwise, the order of GeoJSON. `ST_ForcePolygonCW(geom)`, with the alias `ST_ForceRHR`, makes it the other way round, the order of shapefiles. See the [`ST_IsPolygonCCW`](#st_ispolygonccw-function) example.

#### `ST_Normalize(geom)` {#st_normalize-function}

Rewrites the geometry into the canonical form PostGIS uses, so that geometries differing only in where their rings start, in their direction or in the order of their parts become identical: every ring starts at its smallest point (by X, then Y), shells and closed lines run clockwise and holes counter-clockwise, an open line starts at its smaller end, and holes and the parts of a multi-geometry are sorted in descending order.

<SqlLogicTest id="reference/sql/functions/geometry/st_normalize" />

#### `ST_FlipCoordinates(geom)` {#st_flipcoordinates-function}

Swaps the X and Y of every vertex. Useful for data stored in latitude/longitude order.

<SqlLogicTest id="reference/sql/functions/geometry/st_flipcoordinates" />

#### `ST_Force2D(geom)` {#st_force2d-function}

Drops the Z and M dimensions from the geometry.

<SqlLogicTest id="reference/sql/functions/geometry/st_force2d" />

#### `ST_Force3D(geom[, z])` {#st_force3d-function}

Gives every vertex a Z, the one it has, or else `z`, 0 by default, and drops M. `ST_Force3DM(geom[, m])` does the same for M, and `ST_Force4D(geom[, z, m])` for both. `ST_ForceCollection(geom)` wraps the parts of a geometry in a `GEOMETRYCOLLECTION`, and `ST_SwapOrdinates(geom, ordinates)` swaps two of the coordinates `x`, `y`, `z` and `m`.

<SqlLogicTest id="reference/sql/functions/geometry/st_force3d" />

#### `ST_RemoveRepeatedPoints(geom[, tolerance])` {#st_removerepeatedpoints-function}

Removes consecutive duplicate vertices, and with `tolerance` also those that are at most that far from the one before. From a `MULTIPOINT`, every repeated point is removed, consecutive or not, and the others are returned in the order of their coordinates. A `MULTIPOINT` without repeated points keeps its order.

<SqlLogicTest id="reference/sql/functions/geometry/st_removerepeatedpoints" />

#### `ST_AddPoint(line, point[, position])` {#st_addpoint-function}

Adds a vertex to a line, at its end or before the vertex number `position`. `ST_SetPoint(line, position, point)` replaces a vertex and `ST_RemovePoint(line, position)` removes one. These three count from 0, and `ST_SetPoint` counts from the end when the number is negative.

<SqlLogicTest id="reference/sql/functions/geometry/st_addpoint" />

#### `ST_Scroll(line, point)` {#st_scroll-function}

Makes a closed line start at another one of its vertices. `ST_LineExtend(line, forward[, backward])` makes a line longer at its end, and at its start, in the direction of its last and first segment.

<SqlLogicTest id="reference/sql/functions/geometry/st_scroll" />

#### `ST_SnapToGrid(geom, size)` {#st_snaptogrid-function}

Rounds the coordinates to multiples of `size` and drops what collapses. The result need not be valid; [`ST_ReducePrecision`](#st_reduceprecision-function) keeps it so. `ST_SnapToGrid(geom, size_x, size_y)` has two sizes, `ST_SnapToGrid(geom, x, y, size_x, size_y)` a grid through the point `x`, `y`, and `ST_SnapToGrid(geom, origin, size_x, size_y, size_z, size_m)` sizes for all four axes.

`ST_QuantizeCoordinates(geom, prec_x)` clears the bits that a coordinate with `prec_x` digits after the decimal point doesn't need, so that a table with the result compresses better. Rounded to that many digits, the result is the original.

<SqlLogicTest id="reference/sql/functions/geometry/st_snaptogrid" />

#### `ST_Segmentize(geom, max_length)` {#st_segmentize-function}

Splits the segments of a geometry into equal pieces of at most `max_length`. Do this before [`ST_Transform`](#st_transform-function) when straight lines have to stay where they are.

<SqlLogicTest id="reference/sql/functions/geometry/st_segmentize" />

#### `ST_FilterByM(geom, min[, max, return_m])` {#st_filterbym-function}

Keeps the vertices whose M lies between `min` and `max`, and drops M unless `return_m` is `true`. Together with [`ST_SetEffectiveArea`](#st_simplifyvw-function) it simplifies for any scale. `ST_RemoveSmallParts(geom, min_x, min_y)` removes lines, polygons and holes that are narrower or lower than that, and `ST_RemoveIrrelevantPointsForView(geom, bounds)` the vertices that change nothing within the `BOX2D` `bounds`.

<SqlLogicTest id="reference/sql/functions/geometry/st_filterbym" />

#### `ST_ShiftLongitude(geom)` {#st_shiftlongitude-function}

Moves longitudes from the range -180 to 180 into 0 to 360, so that a shape across the antimeridian is in one piece, and those above 180 back. `ST_WrapX(geom, wrap, move)` splits a geometry at the X `wrap` and moves what is to the left of it by `move`, or what is to the right when `move` is negative.

<SqlLogicTest id="reference/sql/functions/geometry/st_shiftlongitude" />

## Repairing and Splitting Geometries

| Name | Description |
| :--- | :---------- |
| [`ST_MakeValid(geom[, params])`](#st_makevalid-function) | Repairs a geometry that is not valid |
| [`ST_ReducePrecision(geom, gridsize)`](#st_reduceprecision-function) | Rounds the coordinates to a grid and keeps the geometry valid |
| [`ST_Snap(geom, reference, tolerance)`](#st_snap-function) | Moves a geometry onto the vertices of another one close by |
| [`ST_Node(lines)`](#st_node-function) | Splits lines where they cross |
| [`ST_LineMerge(lines[, directed])`](#st_linemerge-function) | Joins lines at their ends |
| [`ST_Polygonize(geom)`](#st_polygonize-function) | Aggregate: returns the polygons that lines enclose |
| [`ST_BuildArea(geom)`](#st_buildarea-function) | Returns the area that rings enclose, with its holes |
| [`ST_SharedPaths(lines1, lines2)`](#st_sharedpaths-function) | Returns the paths that two lines share |
| [`ST_Split(geom, blade)`](#st_split-function) | Splits a line or a polygon |
| [`ST_ClipByBox2D(geom, box)`](#st_clipbybox2d-function) | Returns the part of a geometry in a box, fast |
| [`ST_Subdivide(geom[, maxvertices, gridsize])`](#st_subdivide-function) | Splits a geometry into parts with few vertices, as rows |

#### `ST_MakeValid(geom[, params])` {#st_makevalid-function}

Repairs a geometry that [`ST_IsValid`](#st_isvalid-function) rejects. A valid geometry is returned unchanged.

<SqlLogicTest id="reference/sql/functions/geometry/st_makevalid" />

`params` takes options as `name=value` pairs separated by spaces:

| Option | Values | Default |
| :----- | :----- | :------ |
| `method` | `linework` keeps every edge: what an odd number of rings encloses becomes area, and edges that no longer border an area stay as lines. `structure` keeps the meaning of the rings: it merges the outer rings and takes the holes out of them | `linework` |
| `keepcollapsed` | With `method=structure`, `true` keeps polygons and lines that collapsed to a line or a point | `false` |

<SqlLogicTest id="reference/sql/functions/geometry/st_makevalid_methods" />

#### `ST_ReducePrecision(geom, gridsize)` {#st_reduceprecision-function}

Rounds X and Y to multiples of `gridsize`. Unlike `ST_SnapToGrid`, it keeps a valid geometry valid: polygons are split where they become narrower than the grid, and parts that collapse are dropped. A `gridsize` of 0 changes nothing.

<SqlLogicTest id="reference/sql/functions/geometry/st_reduceprecision" />

#### `ST_Snap(geom, reference, tolerance)` {#st_snap-function}

Moves the vertices of a geometry onto vertices of `reference` that are at most `tolerance` away, and bends its edges to vertices they pass that closely. It closes small gaps between geometries, for example before [`ST_Union`](#st_union-function).

<SqlLogicTest id="reference/sql/functions/geometry/st_snap" />

#### `ST_Node(lines)` {#st_node-function}

Splits lines wherever they cross or touch, and returns every piece once. Anything but lines is an error.

<SqlLogicTest id="reference/sql/functions/geometry/st_node" />

#### `ST_LineMerge(lines[, directed])` {#st_linemerge-function}

Joins lines at the points where exactly two of them end. With `directed`, lines of opposite directions aren't joined.

<SqlLogicTest id="reference/sql/functions/geometry/st_linemerge" />

#### `ST_Polygonize(geom)` {#st_polygonize-function}

As an aggregate, returns a `GEOMETRYCOLLECTION` of the polygons that the lines of a group enclose. The lines have to meet at their ends: split them with [`ST_Node`](#st_node-function) first if they cross. Lines that enclose nothing are left out. `ST_Polygonize(geoms)` does the same for a list.

<SqlLogicTest id="reference/sql/functions/geometry/st_polygonize" />

#### `ST_BuildArea(geom)` {#st_buildarea-function}

Returns the area that the rings of a geometry enclose. A ring inside another one is a hole, a ring inside a hole is area again. The result is `NULL` when nothing is enclosed.

<SqlLogicTest id="reference/sql/functions/geometry/st_buildarea" />

#### `ST_SharedPaths(lines1, lines2)` {#st_sharedpaths-function}

Returns the paths that two lines have in common, as a `GEOMETRYCOLLECTION` of two `MULTILINESTRING`s: first the paths that both run in the same direction, then those they run in opposite directions.

<SqlLogicTest id="reference/sql/functions/geometry/st_sharedpaths" />

#### `ST_Split(geom, blade)` {#st_split-function}

Splits a line at points, or where it meets another line or the border of a polygon, and splits a polygon along lines. The parts come as a `GEOMETRYCOLLECTION`, which has one part when the blade doesn't split the geometry. A blade that runs along a line is an error.

<SqlLogicTest id="reference/sql/functions/geometry/st_split" />

#### `ST_ClipByBox2D(geom, box)` {#st_clipbybox2d-function}

Returns the part of a geometry in a `BOX2D`. It is much faster than [`ST_Intersection`](#st_intersection-function) with the box as a polygon, and doesn't check its input: a geometry that isn't valid gives a result, which may not be valid either.

<SqlLogicTest id="reference/sql/functions/geometry/st_clipbybox2d" />

#### `ST_Subdivide(geom[, maxvertices, gridsize])` {#st_subdivide-function}

Splits a geometry into parts of at most `maxvertices` vertices each, 256 by default and at least 5, and returns a row for each. The lines and polygons of a collection are split one by one. Searches and joins on many small parts are faster than on a few large geometries, whose bounding boxes cover much that isn't in them. `gridsize` rounds the parts as [`ST_ReducePrecision`](#st_reduceprecision-function) does.

<SqlLogicTest id="reference/sql/functions/geometry/st_subdivide" />

## Linear Referencing

| Name | Description |
| :--- | :---------- |
| [`ST_LineInterpolatePoint(line, fraction)`](#st_lineinterpolatepoint-function) | Returns the point at a fraction along a line |
| [`ST_LineInterpolatePoints(line, fraction, repeat)`](#st_lineinterpolatepoints-function) | Returns the points at a repeating fraction along a line |
| [`ST_LineSubstring(line, start_fraction, end_fraction)`](#st_linesubstring-function) | Returns the part of a line between two fractions |
| [`ST_LineLocatePoint(line, point)`](#st_linelocatepoint-function) | Returns the fraction along a line closest to a point |
| [`ST_AddMeasure(line, start_measure, end_measure)`](#st_addmeasure-function) | Gives a line measures that grow along it |
| [`ST_LocateAlong(line, measure[, offset])`](#st_locatealong-function) | Returns the positions on a measured line at a measure |
| [`ST_LocateBetween(geom, start_measure, end_measure[, offset])`](#st_locatebetween-function) | Returns the part of a measured geometry between two measures |
| [`ST_LocateBetweenElevations(geom, start, end)`](#st_addmeasure-function) | Returns the part of a geometry between two heights |
| [`ST_InterpolatePoint(line, point)`](#st_interpolatepoint-function) | Returns the measure of a line at the position closest to a point |
| [`ST_3DLineInterpolatePoint(line, fraction)`](#st_addmeasure-function) | Returns the point at a fraction of the length in space |

#### `ST_LineInterpolatePoint(line, fraction)` {#st_lineinterpolatepoint-function}

Returns the point at `fraction` along a line, where the fraction runs from `0` at the start to `1` at the end.

<SqlLogicTest id="reference/sql/functions/geometry/st_lineinterpolatepoint" />

#### `ST_LineInterpolatePoints(line, fraction, repeat)` {#st_lineinterpolatepoints-function}

Returns the point at `fraction` along a line and, when `repeat` is true, another point at every further multiple of `fraction`, as a `MULTIPOINT`. A `fraction` so small that a geometry can't hold all the points is an error.

#### `ST_LineSubstring(line, start_fraction, end_fraction)` {#st_linesubstring-function}

Returns the part of a line between two fractions of its length. The fractions of a `MULTILINESTRING` run along all of its lines. Where the part touches one of them only at a point, the result is a `GEOMETRYCOLLECTION` with that point. An empty line gives `NULL`.

<SqlLogicTest id="reference/sql/functions/geometry/st_linesubstring" />

#### `ST_LineLocatePoint(line, point)` {#st_linelocatepoint-function}

Returns the fraction along a line at which it passes closest to the given point. An empty line or an empty point gives `NULL`.

<SqlLogicTest id="reference/sql/functions/geometry/st_linelocatepoint" />

#### `ST_AddMeasure(line, start_measure, end_measure)` {#st_addmeasure-function}

Gives the vertices of a line an M that grows evenly along it, from `start_measure` to `end_measure`. `ST_LocateBetweenElevations(geom, start, end)` does for Z what [`ST_LocateBetween`](#st_locatebetween-function) does for M, and `ST_3DLineInterpolatePoint(line, fraction)` measures the length of the line in space.

<SqlLogicTest id="reference/sql/functions/geometry/st_addmeasure" />

#### `ST_LocateAlong(line, measure[, offset])` {#st_locatealong-function}

Returns the positions on a line carrying M values where the measure equals `measure`. A segment that has this measure from end to end gives its midpoint. A positive `offset` moves the result that far to the left of the line's direction, a negative one to the right.

<SqlLogicTest id="reference/sql/functions/geometry/st_locatealong" />

#### `ST_LocateBetween(geom, start_measure, end_measure[, offset])` {#st_locatebetween-function}

Returns the part of a geometry carrying M values that falls between two measures, which can be given in either order. A line that passes through the range more than once gives a `MULTILINESTRING`. Where the line only touches the range the result is a point, and lines and points together are a `GEOMETRYCOLLECTION`. With two equal measures it returns the positions that `ST_LocateAlong` does.

The rings of a polygon are cut where the measure along their edges reaches a bound, and the result is a `MULTIPOLYGON`. A polygon that isn't convex, or has holes, can give one that isn't valid, which [`ST_MakeValid`](#st_makevalid-function) repairs. A collection gives a collection of the parts of its members.

`offset` works as in `ST_LocateAlong`, for points and lines only.

<SqlLogicTest id="reference/sql/functions/geometry/st_locatebetween" />

#### `ST_InterpolatePoint(line, point)` {#st_interpolatepoint-function}

Returns the M value of a line at the position closest to `point`. It is the inverse of `ST_LocateAlong`. An empty line or an empty point gives `NULL`.

## Tracks

A line whose M is a time, and grows from each vertex to the next, is the track of something that moves.

| Name | Description |
| :--- | :---------- |
| [`ST_ClosestPointOfApproach(track1, track2)`](#st_closestpointofapproach-function) | Returns the time at which two tracks are closest |
| [`ST_DistanceCPA(track1, track2)`](#st_closestpointofapproach-function) | Returns their distance at that time |
| [`ST_CPAWithin(track1, track2, distance)`](#st_closestpointofapproach-function) | Returns true if they ever come within a distance |
| [`ST_IsValidTrajectory(line)`](#st_closestpointofapproach-function) | Reports whether a line is a track |

#### `ST_ClosestPointOfApproach(track1, track2)` {#st_closestpointofapproach-function}

Returns the time at which two objects are closest to each other, and `NULL` when the tracks have no time in common. `ST_DistanceCPA(track1, track2)`, or `track1 |=| track2`, returns how close they are then.

<SqlLogicTest id="reference/sql/functions/geometry/st_closestpointofapproach" />

## Coordinate Reference Systems

SereneDB attaches the coordinate reference system to the `GEOMETRY` type itself rather than storing an SRID number alongside each value. See [coordinate reference systems](../types/geometry.md#coordinate-reference-systems) for what sets it and what drops it.

| Name | Description |
| :--- | :---------- |
| [`ST_Transform(geom, to_srid)`](#st_transform-function) | Converts the coordinates into another system |
| [`ST_SRID(geom)`](#st_srid-function) | Returns the SRID of the geometry |
| [`ST_SetSRID(geom, srid)`](#st_srid-function) | Sets the SRID and leaves the coordinates as they are |
| [`ST_CRS(geom)`](#st_crs-function) | Returns the CRS identifier of the geometry |
| [`ST_SetCRS(geom, crs)`](#st_setcrs-function) | Sets the CRS identifier of the geometry |
| [`postgis_srs(auth_name, srid)`, `postgis_srs_all()`, `postgis_srs_codes(auth_name)`, `postgis_srs_search(bounds[, auth_name])`](#postgis_srs-function) | Describes and finds systems |
| [`get_proj4_from_srid(srid)`](#postgis_srs-function) | Returns the PROJ string of a system |
| [`find_srid(schema, table, column)`](#postgis_srs-function) | Returns the SRID of a column |
| [`AddGeometryColumn([[catalog, ]schema, ]table, column, srid, type, dimension)`](#addgeometrycolumn-function) | Adds a geometry column to a table |
| [`UpdateGeometrySRID([[catalog, ]schema, ]table, column, srid)`](#addgeometrycolumn-function) | Changes the SRID of a column and its shapes |
| [`DropGeometryColumn([[catalog, ]schema, ]table, column)`](#addgeometrycolumn-function) | Drops a geometry column |
| [`DropGeometryTable([[catalog, ]schema, ]table)`](#addgeometrycolumn-function) | Drops a table |

#### `ST_Transform(geom, to_srid)` {#st_transform-function}

Converts the coordinates of a geometry into another coordinate reference system. All systems of the EPSG and ESRI registries are known. X is always the longitude or the easting, whatever the order of the axes in the definition of a system.

<SqlLogicTest id="reference/sql/functions/geometry/st_transform" />

The systems can be given in these ways:

| Call | From | To |
| :--- | :--- | :- |
| `ST_Transform(geom, to_srid)` | The SRID of the geometry | The SRID `to_srid`, which the result has |
| `ST_Transform(geom, to_proj)` | The SRID of the geometry | The text `to_proj`. The result has no SRID |
| `ST_Transform(geom, from_proj, to_srid)`, `ST_Transform(geom, from_proj, to_proj)` | The text `from_proj` | As above |

A text is an identifier such as `EPSG:25833`, a name such as `WGS 84 / UTM zone 33N`, a PROJ string, WKT 1, WKT 2 or PROJJSON. A definition counts as it is written, also when it carries the identifier of a system that differs from it. The text can also come from a column, so that each row has its own system:

<SqlLogicTest id="reference/sql/functions/geometry/st_transform_rows" />

Only the vertices are converted, so a long segment ends up straight in the new system: [`ST_Segmentize`](#st_segmentize-function) adds vertices before. Z is kept as it is, except to and from geocentric systems, and between three-dimensional systems with different datums. A geometry without an SRID, a system that isn't known, a place that a system can't show, such as the far side of the globe on an orthographic map, and a position beyond the edge of a map are an error.

A cylindrical map, such as the Web Mercator map of `EPSG:3857`, has no edge in the east and the west: a position further out is the place that the next copy of the map shows there. In the other direction a longitude beyond 180 degrees starts again at -180. With `+over` in a PROJ string, longitudes count on in both directions.

A geocentric system, such as `EPSG:4978`, has the coordinates X, Y and Z. A geometry without Z gets only the first two of them, so add a height before, with [`ST_Force3D`](#st_force3d-function).

Between two datums, `ST_Transform` uses the transformation of the EPSG registry that is most accurate at each place, also for the datums of ESRI's systems, and without grid files. Where the most accurate one needs a grid file, as from DHDN to ETRS89 in Germany, the result can be off by up to a few meters. The movement of continents between the epochs of two global systems isn't taken into account.

#### `ST_SRID(geom)` {#st_srid-function}

Returns the SRID of a geometry, or 0 when it has none. `ST_SetSRID(geom, srid)` sets it, for coordinates that are already in that system.

<SqlLogicTest id="reference/sql/functions/geometry/st_srid" />

#### `ST_CRS(geom)` {#st_crs-function}

Returns the Coordinate Reference System (CRS) identifier of the geometry, and `NULL` when its type names none. A `GEOGRAPHY` whose type names none is in `OGC:CRS84`.

<SqlLogicTest id="reference/sql/functions/geometry/st_crs" />

#### `ST_SetCRS(geom, crs)` {#st_setcrs-function}

Sets the Coordinate Reference System (CRS) identifier of the geometry. The coordinates are left as they are; only the label changes.

<SqlLogicTest id="reference/sql/functions/geometry/st_setcrs" />

#### `postgis_srs(auth_name, srid)` {#postgis_srs-function}

Returns a row with the name of a coordinate reference system, its definitions and the area it is made for. `postgis_srs_all()` returns all systems, `postgis_srs_codes(auth_name)` the numbers of a registry, and `postgis_srs_search(bounds[, auth_name])` the systems for a place given in longitudes and latitudes, those for the smallest area first.

<SqlLogicTest id="reference/sql/functions/geometry/postgis_srs" />

The table `spatial_ref_sys` has the definitions as PostGIS spells them. It is read-only:

<SqlLogicTest id="reference/sql/functions/geometry/spatial_ref_sys" />

The views `geometry_columns` and `geography_columns` list the columns of all tables with their SRID, type and number of axes, and `find_srid(schema, table, column)` returns the SRID of one. `postgis_typmod_type`, `postgis_typmod_srid` and `postgis_typmod_dims` read them from the type modifier of a column in `pg_attribute`.

#### `AddGeometryColumn([[catalog, ]schema, ]table, column, srid, type, dimension)` {#addgeometrycolumn-function}

Adds a geometry column to a table, like `ALTER TABLE ... ADD COLUMN` with the type `geometry(type, srid)`, and returns a line that describes it. The `dimension` is the number of axes: 3 stands for X, Y and Z, or for X, Y and M when the type ends in `M`. The scripts that `shp2pgsql` writes use this function, so they load as they are.

`UpdateGeometrySRID([[catalog, ]schema, ]table, column, srid)` changes the SRID of a column and of the shapes in it, whose coordinates stay as they are. `DropGeometryColumn([[catalog, ]schema, ]table, column)` drops a geometry column, and `DropGeometryTable([[catalog, ]schema, ]table)` a table if it exists.

<SqlLogicTest id="reference/sql/functions/geometry/addgeometrycolumn" />

<a id="spheroidal-measurements"></a>

## Geography Functions {#geography-functions}

These functions take a [`GEOGRAPHY`](../types/geography.md), whose coordinates are longitudes and latitudes, and compute on the globe. Distances, lengths and radii are in meters, areas in square meters. The edges of lines and polygons are the shortest ways on the globe, and shapes may cross the antimeridian or contain a pole.

| Function | On the globe |
| :------- | :----------- |
| [`ST_Distance(geog1, geog2[, use_spheroid])`](#geography-distances) | The shortest distance |
| [`ST_DWithin(geog1, geog2, distance[, use_spheroid])`](#geography-distances) | Whether two shapes are within a distance |
| [`ST_DistanceSphere(geom1, geom2[, radius])`](#st_distancesphere-function) | The distance on a sphere, also between geometries |
| [`ST_DistanceSpheroid(geom1, geom2[, spheroid])`](#st_distancesphere-function) | The distance on a given ellipsoid |
| [`ST_Length(geog[, use_spheroid])`](#st_length_geography-function) | The length of lines |
| [`ST_Area(geog[, use_spheroid])`](#st_area_geography-function) | The area |
| [`ST_Perimeter(geog[, use_spheroid])`](#st_perimeter_geography-function) | The perimeter of polygons |
| [`ST_Azimuth(geog1, geog2)`](#geography-distances) | The direction in which the shortest way starts, in radians clockwise from north |
| [`ST_Project(geog, distance, azimuth)`](#st_project-function) | The point at a distance in a direction |
| `ST_Intersects`, `ST_Covers`, `ST_CoveredBy` | Whether shapes meet or cover each other |
| [`ST_Buffer(geog, radius[, options])`](#geography-buffer) | The area within a radius |
| [`ST_Intersection(geog1, geog2)`](#geography-buffer) | What two shapes share |
| `ST_ClosestPoint`, `ST_ShortestLine` | The nearest places of two shapes |
| `ST_Centroid(geog[, use_spheroid])` | The centre of mass |
| `ST_Segmentize(geog, max_length)` | The shape with vertices added along its edges |
| `ST_LineInterpolatePoint`, `ST_LineInterpolatePoints`, `ST_LineSubstring`, `ST_LineLocatePoint` | The functions of [linear referencing](#linear-referencing) |
| `&&`, `<->` | The [operators](#geometry-operators) |

`GeometryType`, `ST_IsEmpty`, `ST_Summary`, `ST_GeoHash`, the functions for the SRID and those that [write a format](#reading-and-writing-formats) take a `GEOGRAPHY` too.

`use_spheroid` is `true` by default: distances and areas are those of the ellipsoid of the coordinate reference system, WGS 84 by default. With `false` they are those of a sphere, which is faster and up to about 0.5% off.

#### Distances and directions {#geography-distances}

<SqlLogicTest id="reference/sql/functions/geometry/geography_distance" />

#### Buffers and intersections {#geography-buffer}

The corners of an `ST_Buffer` lie at `radius` from the shape, exactly for a point and otherwise to about 1% of the radius, everywhere on the globe and also for shapes as large as a continent. It takes the [options](#st_buffer-function) for a geometry. The radius can be at most a quarter of the way around the globe, 10,007 km. For `ST_Buffer`, the shape, and for `ST_Intersection`, one of the two, has to lie on one half of the globe.

<SqlLogicTest id="reference/sql/functions/geometry/geography_buffer" />

<a id="st_distance_sphere-function"></a>

#### `ST_DistanceSphere(geom1, geom2[, radius])` {#st_distancesphere-function}

Returns the great-circle distance between two geometries in meters, treating the earth as a sphere, with a radius of 6,371,008.8 meters or `radius`. The coordinates are longitudes and latitudes. The example measures one degree along the equator.

<SqlLogicTest id="reference/sql/functions/geometry/st_distancesphere" />

`ST_DistanceSpheroid(geom1, geom2[, spheroid])` measures on an ellipsoid, WGS 84 or one written as `SPHEROID["GRS 80",6378137,298.257222101]` with its name, equatorial radius and inverse flattening. The type `spheroid` holds such a text and checks it. `ST_LengthSpheroid(geom, spheroid)` returns the length of lines and of the rings of polygons on one, and `ST_Length2DSpheroid` leaves out their heights.

<a id="st_length_spheroid-function"></a>

#### `ST_Length(geog[, use_spheroid])` {#st_length_geography-function}

Returns the length of the lines of a geography in meters. The example spans one degree of longitude at the equator.

<SqlLogicTest id="reference/sql/functions/geometry/st_length_geography" />

<a id="st_area_spheroid-function"></a>

#### `ST_Area(geog[, use_spheroid])` {#st_area_geography-function}

Returns the area of a geography in square meters.

<SqlLogicTest id="reference/sql/functions/geometry/st_area_geography" />

<a id="st_perimeter_spheroid-function"></a>

#### `ST_Perimeter(geog[, use_spheroid])` {#st_perimeter_geography-function}

Returns the perimeter of the polygons of a geography in meters.

<SqlLogicTest id="reference/sql/functions/geometry/st_perimeter_geography" />

## Clusters

These functions find groups of geometries that are close to each other. The window functions number the groups and need an `OVER` clause, whose `PARTITION BY` separates the rows into sets of their own.

| Name | Description |
| :--- | :---------- |
| [`ST_ClusterDBSCAN(geom, eps, minpoints) OVER (...)`](#st_clusterdbscan-function) | Window function: numbers dense clusters |
| [`ST_ClusterKMeans(geom, k[, max_radius]) OVER (...)`](#st_clusterkmeans-function) | Window function: splits the rows into `k` clusters |
| [`ST_ClusterWithinWin(geom, distance) OVER (...)`, `ST_ClusterIntersectingWin(geom) OVER (...)`](#st_clusterwithin-function) | Window function: numbers groups of connected geometries |
| [`ST_ClusterWithin(geom, distance)`, `ST_ClusterIntersecting(geom)`](#st_clusterwithin-function) | Aggregate: returns the groups as a list of collections |

#### `ST_ClusterDBSCAN(geom, eps, minpoints) OVER (...)` {#st_clusterdbscan-function}

Numbers clusters from 0 with the DBSCAN algorithm. A geometry with at least `minpoints` geometries within `eps`, itself included, forms a cluster with them, and clusters that share such a geometry are one. A geometry that belongs to none gets `NULL`.

<SqlLogicTest id="reference/sql/functions/geometry/st_clusterdbscan" />

#### `ST_ClusterKMeans(geom, k[, max_radius]) OVER (...)` {#st_clusterkmeans-function}

Splits the geometries into `k` clusters around their centers with the k-means algorithm, by their centroids. The M of a point is its weight. With `max_radius`, there are more clusters if it takes them to keep each one within that radius.

<SqlLogicTest id="reference/sql/functions/geometry/st_clusterkmeans" />

#### `ST_ClusterWithin(geom, distance)` {#st_clusterwithin-function}

As an aggregate, returns a list with a `GEOMETRYCOLLECTION` for each group of geometries that are connected by steps of at most `distance`. `ST_ClusterIntersecting(geom)` connects those that intersect. As window functions, `ST_ClusterWithinWin(geom, distance)` and `ST_ClusterIntersectingWin(geom)` number the groups.

<SqlLogicTest id="reference/sql/functions/geometry/st_clusterwithin" />

## Coverages

A coverage is a set of polygons that share their edges and don't overlap, such as districts or parcels. These functions work on all polygons of a set together, one per row, so that they still fit afterwards. The window functions need an `OVER` clause.

| Name | Description |
| :--- | :---------- |
| [`ST_CoverageInvalidEdges(geom[, tolerance]) OVER (...)`](#st_coveragesimplify-function) | Window function: returns the edges that don't fit |
| [`ST_CoverageClean(geom[, gap_width, snapping_distance, merge_strategy]) OVER (...)`](#st_coverageclean-function) | Window function: removes gaps and overlaps |
| [`ST_CoverageSimplify(geom, tolerance[, simplify_boundary]) OVER (...)`](#st_coveragesimplify-function) | Window function: simplifies shared edges once |
| [`ST_CoverageUnion(geom)`](#st_coverageunion-function) | Aggregate: returns the union, faster than `ST_Union` |

#### `ST_CoverageSimplify(geom, tolerance[, simplify_boundary]) OVER (...)` {#st_coveragesimplify-function}

Simplifies the edges of polygons as [`ST_SimplifyVW`](#st_simplifyvw-function) does, with the square of `tolerance` as the area, so that neighbours still share them. The outer edges of the set stay as they are when `simplify_boundary` is `false`.

`ST_CoverageInvalidEdges(geom[, tolerance])` returns the edges at which a polygon overlaps another one or doesn't match its edges, and `NULL` when there are none. With `tolerance`, edges along a gap up to that width count too. Check a set with it before simplifying.

<SqlLogicTest id="reference/sql/functions/geometry/st_coveragesimplify" />

#### `ST_CoverageClean(geom[, gap_width, snapping_distance, merge_strategy]) OVER (...)` {#st_coverageclean-function}

Makes polygons fit: vertices within `snapping_distance` are snapped together, an overlap goes to one of its polygons, and a gap up to `gap_width` wide, 0 by default, to the neighbour with the longest border. `merge_strategy` says which polygon gets an overlap: the one with the longest border around it, `MERGE_LONGEST_BORDER`, the default, the largest or smallest one, `MERGE_MAX_AREA` or `MERGE_MIN_AREA`, or the first one, `MERGE_MIN_INDEX`.

<SqlLogicTest id="reference/sql/functions/geometry/st_coverageclean" />

#### `ST_CoverageUnion(geom)` {#st_coverageunion-function}

As an aggregate, returns the union of the polygons of a coverage. It only drops the edges that two polygons share, which is much faster than [`ST_Union`](#st_union-aggregate).

<SqlLogicTest id="reference/sql/functions/geometry/st_coverageunion" />

## Spatial Ordering and Tiling

| Name | Description |
| :--- | :---------- |
| [`ST_Hilbert(geom[, bounds])`](#st_hilbert-function) | Returns the Hilbert curve index of the geometry's centre |
| [`ST_Hilbert(x, y, bounds)`](#st_hilbert-xy-function) | Returns the Hilbert curve index of a coordinate pair |
| [`ST_QuadKey(point, level)`](#st_quadkey-function) | Returns the Bing Maps quadkey for a point at a zoom level |
| [`ST_QuadKey(longitude, latitude, level)`](#st_quadkey-lonlat-function) | Returns the Bing Maps quadkey for a longitude and latitude |
| [`ST_TileEnvelope(zoom, x, y[, bounds, margin])`](#st_tileenvelope-function) | Returns the extent of an XYZ tile |
| [`ST_AsMVTGeom(geom, bounds[, extent, buffer, clip_geom])`](#st_asmvtgeom-function) | Moves a geometry into the cells of a vector tile |
| [`ST_AsMVT(row[, name, extent, geom_name, feature_id_name])`](#st_asmvt-function) | Aggregate: returns rows as a layer of a vector tile |

#### `ST_Hilbert(geom[, bounds])` {#st_hilbert-function}

Returns the Hilbert curve index of the geometry's centre, which sorts nearby geometries close together. The optional `bounds` is the box, such as one from `ST_Extent`, that the curve covers. A centre outside of it counts as the nearest point on its edge.

<SqlLogicTest id="reference/sql/functions/geometry/st_hilbert" />

#### `ST_Hilbert(x, y, bounds)` {#st_hilbert-xy-function}

Returns the Hilbert curve index of the coordinate pair `x`, `y` within the box `bounds`. A pair outside of it counts as the nearest point on its edge.

#### `ST_QuadKey(point, level)` {#st_quadkey-function}

Returns the Bing Maps quadkey for a point at zoom level `level`.

<SqlLogicTest id="reference/sql/functions/geometry/st_quadkey" />

#### `ST_QuadKey(longitude, latitude, level)` {#st_quadkey-lonlat-function}

Returns the Bing Maps quadkey for a longitude and latitude at zoom level `level`.

#### `ST_TileEnvelope(zoom, x, y[, bounds, margin])` {#st_tileenvelope-function}

Returns the extent of an XYZ tile as a polygon, in Web Mercator coordinates by default. `bounds` is the extent of the tile of zoom level 0, for another tile grid, and `margin` grows the tile on each side by that part of its size.

<SqlLogicTest id="reference/sql/functions/geometry/st_tileenvelope" />

#### `ST_AsMVTGeom(geom, bounds[, extent, buffer, clip_geom])` {#st_asmvtgeom-function}

Moves a geometry into the cells of a [vector tile](https://github.com/mapbox/vector-tile-spec). `bounds` is the `BOX2D` of the tile in the coordinates of the geometry, `extent` the number of cells in each direction, 4096 by default. X grows from the left edge of the tile and Y from its upper edge.

Vertices are rounded to cells, and those on a straight line are dropped. A polygon that rounding or its own flaws make invalid is repaired. What is further than `buffer` cells from the tile, 256 by default, is cut off, unless `clip_geom` is `false`. Of a `GEOMETRYCOLLECTION`, only the parts of the highest dimension are kept. The result is `NULL` when nothing visible is left.

<SqlLogicTest id="reference/sql/functions/geometry/st_asmvtgeom" />

#### `ST_AsMVT(row[, name, extent, geom_name, feature_id_name])` {#st_asmvt-function}

As an aggregate, returns the rows of a group as one layer of a Mapbox Vector Tile, a `BYTEA` to send to a map library. `row` is the alias of a subquery, whose geometry column gives the features, usually made with [`ST_AsMVTGeom`](#st_asmvtgeom-function), and whose other columns become their properties:

<SqlLogicTest id="reference/sql/functions/geometry/st_asmvt" />

| Parameter | Description | Default |
| :-------- | :---------- | :------ |
| `name` | The name of the layer | `default` |
| `extent` | The number of cells of the tile in each direction, the same as for `ST_AsMVTGeom` | `4096` |
| `geom_name` | The geometry column | the first one |
| `feature_id_name` | A column with the ids of the features, of any integer type, signed or not. A `NULL` or negative one leaves the feature without an id | no ids |

Integers, floating-point numbers, booleans and text keep their type as properties, and other types become text. Each key of a `JSON` object is a property of its own, unless its value is an object, an array or `null`. A row whose geometry is `NULL` or empty is left out, and a group without features gives an empty `BYTEA`. Concatenate the layers of a tile with `||`.

## Names of DuckDB's Spatial Extension

Functions have the names and arguments of PostGIS. For a query written for the spatial extension of DuckDB, use these:

| In DuckDB | In SereneDB |
| :-------- | :---------- |
| `ST_Area_Spheroid(geom)`, `ST_Length_Spheroid(geom)`, `ST_Perimeter_Spheroid(geom)` | `ST_Area(geom::GEOGRAPHY)`, `ST_Length(geom::GEOGRAPHY)`, `ST_Perimeter(geom::GEOGRAPHY)`, with the longitude in `X` |
| `ST_Distance_Spheroid(a, b)`, `ST_DWithin_Spheroid(a, b, distance)` | `ST_Distance(a::GEOGRAPHY, b::GEOGRAPHY)`, `ST_DWithin(a::GEOGRAPHY, b::GEOGRAPHY, distance)`, with the longitude in `X` |
| `ST_Distance_Sphere(a, b)` | `ST_DistanceSphere(a, b)`, with the longitude in `X` |
| `ST_Extent_Agg(geom)`, `ST_Envelope_Agg(geom)` | `ST_Extent(geom)`, an aggregate that returns a `BOX2D`. Cast it to `GEOMETRY` for a polygon |
| `ST_Extent(geom)`, `ST_Extent_Approx(geom)` | `Box2D(geom)` |
| `ST_AsHEXWKB(geom)` | `ST_AsHEXEWKB(geom)`, or `encode(ST_AsBinary(geom), 'hex')` for WKB without an SRID |
| `ST_GeomFromHEXWKB(text)`, `ST_GeomFromHEXEWKB(text)` | `text::GEOMETRY` |
| `ST_GeomFromText(text, ignore_invalid := true)` | `TRY(ST_GeomFromText(text))` |
| `unnest(ST_Dump(geom))` | `ST_Dump(geom)`, which returns a row per part |
| `ST_Union_Agg(geom)`, `ST_MemUnion_Agg(geom)`, `ST_Intersection_Agg(geom)` | `ST_Union(geom)`, `ST_MemUnion(geom)`, `ST_Intersection(geom)`, which are aggregates too |
| `ST_ReadSHP(file)`, `shapefile_meta(files)` | [`read_shapefile(files)`, `shapefile_metadata(files)`](../../../data/formats/shapefile.md) |
| `ST_ReadOSM(file)` | [`read_osm(files)`](../../../data/formats/osm.md) |
| `POINT_2D`, `LINESTRING_2D`, `POLYGON_2D`, `BOX_2D`, `WKB_BLOB` | `GEOMETRY` for the shapes, `BOX2D` for the box and `BYTEA` for WKB |

## Differences from PostGIS

### How geometries are displayed

A `GEOMETRY` sent to a client is rendered as upper-case hexadecimal EWKB, byte for byte what PostGIS sends for a geometry without an SRID:

```sql
SELECT 'POINT(1 2)'::GEOMETRY;
-- 0101000000000000000000F03F0000000000000040
```

Wrap the value in `ST_AsText` for the readable spelling, as the examples on this page do.

### Identifying the coordinate reference system

The coordinate reference system belongs to the type of a column or expression, not to each value. `ST_SRID` and `ST_SetSRID` take it by number, `ST_CRS` and `ST_SetCRS` by name, such as `EPSG:3857`. See [coordinate reference systems](../types/geometry.md#coordinate-reference-systems) for what drops it.

### PostGIS functions that are not available

Calling one of these reports that the function does not exist.

| Not available | Closest thing that is |
| :------------ | :-------------------- |
| `ST_Letters` | -- |
| `ST_TransformPipeline`, `ST_InverseTransformPipeline` | [`ST_Transform`](#st_transform-function) with PROJ strings |
| `ST_LineToCurve`, `ST_ForceCurve`, `ST_CurveN`, `ST_NumCurves` | Arcs don't exist: `ST_HasArc(geom)` is always false, and `ST_CurveToLine(geom)` returns its input |
| `ST_PatchN`, `ST_NumPatches` | -- |
| `ST_FromFlatGeobuf`, `ST_FromFlatGeobufToTable` | [`read_flatgeobuf`](../../../data/formats/flatgeobuf.md) |
| `CREATE EXTENSION postgis` | Not needed. `postgis_version()`, `postgis_full_version()`, `postgis_lib_version()` and the other version functions report the version of PostGIS whose functions these are |

`ST_ForceSFS(geom)` and `postgis_addbbox(geom)`, `postgis_dropbbox(geom)` and `postgis_hasbbox(geom)` exist for queries that call them, and change nothing.

### Functions with other results

-   **Broken coordinates**: a distance or a line between shapes that have no vertex with numbers is `NULL`, and functions that need all vertices raise an error, where PostGIS returns arbitrary numbers. A `GEOGRAPHY` with one is an error.
-   **WKB** has nothing after its end, where PostGIS ignores what follows, and a number in WKT may have a `+`.
-   **Empty points** give `NULL` in `ST_Azimuth` and `ST_MakeBox2D`, an error in PostGIS. `ST_MakePolygon` leaves out a hole that is `NULL`.
-   **`ST_DWithin(a, b, ST_Distance(a, b))`** is true for every two shapes. Rounding makes it false in PostGIS for many pairs of a `GEOGRAPHY`.
-   **`ST_Distance`, `ST_ClosestPoint` and `ST_ShortestLine` of a `GEOGRAPHY`** find the places with the shortest distance on the spheroid. PostGIS measures between the places that are nearest on a sphere, which can be up to 0.7% farther apart.
-   **A line without length** has every fraction of it at its place, also for `ST_LineInterpolatePoints`. A fraction that is not a number is an error.
-   **`ST_TileEnvelope`** is right for the last tiles of zoom level 31 too.
-   **`ST_Buffer` of a closed line that crosses itself** covers everything within the radius. PostGIS leaves parts of it out.
-   **`ST_Buffer` and `ST_Intersection` of a `GEOGRAPHY`** compute on the globe, where PostGIS projects both to one flat plane.
-   **`ST_Covers` and `ST_CoveredBy` of a `GEOGRAPHY`** count the boundary for lines and polygons too, so a polygon covers itself and its edges, and land with a seam to a pole, such as the outline of Antarctica, covers what lies across the seam. PostGIS counts the boundary only for points.
-   **`ST_Area(geog, false)`** measures on a sphere that has the same surface as the spheroid. A square of one degree at the equator comes out within a millionth of its area on the spheroid, in PostGIS 0.2% too small.
-   **`<<->>`** is the distance in all axes that both have, M included. PostGIS adds the difference in M after it found the nearest places without it.
-   **`ST_Transform`** has no grid files and doesn't move coordinates between epochs, see [above](#st_transform-function). It is exact near the poles of world maps and in the middle of Van der Grinten's, where PostGIS is off by up to kilometers, and it refuses positions beyond the edge of a map for which PostGIS returns some other place.
-   **Clusters** are numbered in the order of their first rows. `ST_ClusterKMeans` may split the rows in another way, and none of its `k` clusters is empty as long as there are enough different places.
-   **`ST_MemCollect`** is the same as `ST_Collect`, also for a single geometry.
-   **`ST_MakeValid`** reports an option it doesn't know, which PostGIS ignores. A `MULTILINESTRING` that has a line without length loses only that line, and its other lines aren't split. `ST_Node` treats such a line the same way.
-   **`ST_IsValidReason` and `ST_IsValidDetail`** give the place of the problem with `flags` too.
-   **`ST_Buffer`** applies `side` to lines only, where PostGIS changes polygons too, and keeps every part of a `GEOMETRYCOLLECTION`. With `side` or flat ends it covers everything within the distance also where a line bends more tightly than the distance or crosses itself, and a closed line has no ends. `ST_OffsetCurve` of a closed line is closed.
-   **`ST_Split`** returns the parts of a line in their order along it, and splits it every time it passes the point.
-   **`ST_Subdivide`** cuts at vertices where it can and puts a point into one part only, so its parts differ. Pieces of one line or polygon that lie in the same box stay together as one part, where PostGIS returns a row for each. It keeps the lines and points beside the polygons of a `GEOMETRYCOLLECTION`.
-   **`ST_LargestEmptyCircle`** finds the best center itself, where PostGIS stops within `tolerance` of it, also in a `boundary` without area.
-   **`ST_ConcaveHull`** of polygons is their convex hull for a `fraction` of 1. For smaller ones only the edges across their bays count, so PostGIS fits closer with the same `fraction`.
-   **`ST_Snap`** gives a vertex it adds the height and measure the edge has there when `reference` has no Z.
-   **M coordinates** are kept by the functions that only remove, reorder or shift vertices, such as `ST_Simplify`, `ST_SimplifyPreserveTopology`, `ST_Normalize` and `ST_Snap`.
-   **`ST_Intersection(geom)`** as an aggregate has no counterpart in PostGIS.
-   **`ST_AsTWKB`** keeps 5 digits of longitudes and latitudes unless told otherwise, where PostGIS keeps none.
-   **`ST_AsMVTGeom`** keeps small and thin polygons that still cover a cell, and rounds the vertices on the edge of the buffer to the nearest cell. The result has no Z and M.
-   **`ST_AsMVT`** makes properties of the keys of `JSON` too, not only of `JSONB`, but not of a `null`, an array or an object among their values, keeps numbers above 2^63 exact, and leaves out rows with an empty geometry.
-   **Empty geometries** lie in every box for `~` and `@`, and hold only other empty ones.
-   **An empty point** as the position, factor or origin for `ST_AddPoint`, `ST_SetPoint`, `ST_Scale`, `ST_Rotate`, `ST_SnapToGrid` or `ST_Scroll` gives `NULL`.
-   **`ST_Expand`** by a negative distance that leaves nothing gives `NULL` for a box and an empty polygon for a geometry, where PostGIS swaps the corners.
-   **`ST_RemoveRepeatedPoints`** keeps the empty lines of a `GEOMETRYCOLLECTION`.
-   **`ST_AsGeoJSON(row, ...)`** takes the name of the column and the digits once for the whole query, not from every row.
-   **`ST_ClosestPointOfApproach`, `ST_DistanceCPA` and `ST_CPAWithin`** take tracks of a single vertex, and give `NULL` for one without vertices, both an error in PostGIS. So does `ST_InterpolatePoint`, which gives `NULL` for an empty point as well.
-   **`ST_Project`** of a `GEOGRAPHY` gives `NULL` for an empty point, and the point itself between two equal ones.
-   **`ST_CoverageSimplify`** gives `NULL` for a tolerance that is `NULL`.
-   **`ST_GeomFromGML`** follows a member that is only a link to a geometry elsewhere in the text.
-   **SRIDs above 999999** are an error, where PostGIS changes them to another number.
-   **`CREATE FUNCTION` and `PREPARE`** keep the shape and the SRID of a type such as `GEOMETRY(Point, 4326)`, because the SRID belongs to the type: another shape or SRID is an error, where PostgreSQL ignores what is in the parentheses.
