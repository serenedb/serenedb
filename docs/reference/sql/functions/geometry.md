---
redirect_from:
    - /docs/sql/functions/geometry
title: "Geometry functions: build, measure, test"
sidebar_label: Geometry Functions
description: "Build shapes, test relations such as ST_Intersects and measure distances with ST_ functions on GEOMETRY values. Lists the differences from PostGIS."
split: headings
sidebar_position: 16
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

This section describes the built-in functions for examining and manipulating [`GEOMETRY`](../types/geometry.md) values.

Function names, arguments and results follow PostGIS. [Differences from PostGIS](#differences-from-postgis) at the end of this page lists where they don't.

A [`GEOGRAPHY`](../types/geography.md) goes into the `&&` operator, `ST_AsWKT`, `ST_AsWKB`, `ST_AsGeoJSON`, `ST_Intersects_Extent`, `ST_CRS` and `ST_SetCRS`, and gives its coordinates as a `GEOMETRY` does, as in `(place).x`. For the other functions, cast it to `GEOMETRY`: they then compute on the flat plane, in degrees.

## Geometry Operators

The table below lists the operators that can be used with `GEOMETRY` and `GEOGRAPHY` values.

| Operator | Description | Example | Result |
| :------- | :---------- | :------ | :----- |
| `&&` | Returns true if the geometries bounding boxes intersect. A `nan` coordinate leaves that axis of a box unbounded. [`ST_Intersects_Extent`](#st_intersects_extent-function) also checks that they share a coordinate reference system. | `'POINT(5 5)'::GEOMETRY && 'LINESTRING(0 0, 10 20)'::GEOMETRY` | `true` |

## Constructing Geometries

| Name | Description |
| :--- | :---------- |
| [`ST_Point(x, y)`](#st_point-function) | Creates a point from an X and a Y coordinate |
| [`ST_MakeLine(start, end)`](#st_makeline-function) | Creates a line between two points |
| [`ST_MakeLine(geoms)`](#st_makeline-list-function) | Creates a line through a list of points |
| [`ST_MakePolygon(shell[, holes])`](#st_makepolygon-function) | Creates a polygon from a closed ring, optionally with holes |
| [`ST_MakeEnvelope(min_x, min_y, max_x, max_y)`](#st_makeenvelope-function) | Creates a rectangular polygon from minimum and maximum bounds |
| [`ST_Collect(geoms)`](#st_collect-function) | Collects a list of geometries into a multi-geometry |
| [`ST_Points(geom)`](#st_points-function) | Collects every vertex of a geometry into a `MULTIPOINT` |
| [`ST_Multi(geom)`](#st_multi-function) | Wraps a single geometry in the matching multi-geometry |

#### `ST_Point(x, y)` {#st_point-function}

Creates a point from an X and a Y coordinate.

<SqlLogicTest id="reference/sql/functions/geometry/st_point" />

#### `ST_MakeLine(start, end)` {#st_makeline-function}

Creates a line from the point `start` to the point `end`.

<SqlLogicTest id="reference/sql/functions/geometry/st_makeline" />

#### `ST_MakeLine(geoms)` {#st_makeline-list-function}

Creates a line through a list of points, in list order.

#### `ST_MakePolygon(shell[, holes])` {#st_makepolygon-function}

Creates a polygon from the closed ring `shell`. The optional `holes` supplies a list of interior rings.

<SqlLogicTest id="reference/sql/functions/geometry/st_makepolygon" />

#### `ST_MakeEnvelope(min_x, min_y, max_x, max_y)` {#st_makeenvelope-function}

Creates a rectangular polygon from `min_x`, `min_y`, `max_x` and `max_y`.

<SqlLogicTest id="reference/sql/functions/geometry/st_makeenvelope" />

#### `ST_Collect(geoms)` {#st_collect-function}

Collects an array of geometries into one geometry. Geometries of one type become the matching multi-geometry, mixed types become a `GEOMETRYCOLLECTION`. `NULL` elements are skipped, and an empty array or an array of only `NULL`s yields `NULL`, as in PostGIS.

<SqlLogicTest id="reference/sql/functions/geometry/st_collect" />

#### `ST_Points(geom)` {#st_points-function}

Collects every vertex of a geometry into a `MULTIPOINT`.

<SqlLogicTest id="reference/sql/functions/geometry/st_points" />

#### `ST_Multi(geom)` {#st_multi-function}

Wraps a single geometry in the matching multi-geometry. A geometry that is already a multi-geometry is returned unchanged.

<SqlLogicTest id="reference/sql/functions/geometry/st_multi" />

## Reading and Writing Formats

| Name | Description | Aliases |
| :--- | :---------- | :------ |
| [`ST_GeomFromText(wkt[, srid])`](#st_geomfromtext-function) | Creates a geometry from Well-Known Text (WKT) | |
| [`ST_GeomFromWKB(wkb)`](#st_geomfromwkb-function) | Creates a geometry from Well-Known Binary (WKB) | |
| [`ST_GeomFromGeoJSON(geojson)`](#st_geomfromgeojson-function) | Creates a geometry from a GeoJSON object | |
| [`ST_GeogFromText(wkt)`](#st_geogfromtext-function) | Creates a geography from Well-Known Text (WKT) | `ST_GeographyFromText` |
| [`ST_GeogFromWKB(wkb)`](#st_geogfromwkb-function) | Creates a geography from Well-Known Binary (WKB) | |
| [`ST_AsWKT(geom)`](#st_aswkt-function) | Returns the Well-Known Text (WKT) representation | `ST_AsText` |
| [`ST_AsWKB(geom)`](#st_aswkb-function) | Returns the Well-Known Binary (WKB) representation | `ST_AsBinary` |
| [`ST_AsHEXEWKB(geom)`](#st_ashexewkb-function) | Returns the EWKB representation as a hexadecimal string | |
| [`ST_AsGeoJSON(geom)`](#st_asgeojson-function) | Returns the GeoJSON representation | |
| [`ST_AsSVG(geom[, rel, maxdecimaldigits])`](#st_assvg-function) | Returns the SVG path data for the geometry | |

#### `ST_GeomFromText(wkt[, srid])` {#st_geomfromtext-function}

Creates a geometry from Well-Known Text (WKT). It reads the same WKT as a [cast to `GEOMETRY`](../types/geometry.md#types-of-geometries), but not the hexadecimal WKB that a cast takes too. A coordinate too large for a `DOUBLE` becomes infinity, and text that can't be read is an error that gives the offset of the problem.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromtext" />

`TRY` gives `NULL` instead of an error for text that does not parse.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromtext_try" />

#### `ST_GeomFromWKB(wkb)` {#st_geomfromwkb-function}

Creates a geometry from Well-Known Binary (WKB) representation. WKB whose parts have different dimensions, or that has a part its type can't hold, such as a line in a `MULTIPOINT`, is an error.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromwkb" />

#### `ST_GeomFromGeoJSON(geojson)` {#st_geomfromgeojson-function}

Creates a geometry from a GeoJSON object.

<SqlLogicTest id="reference/sql/functions/geometry/st_geomfromgeojson" />

#### `ST_GeogFromText(wkt)` {#st_geogfromtext-function}

Creates a [`GEOGRAPHY`](../types/geography.md) from Well-Known Text (WKT), which may start with `SRID=4326;`. Longitudes and latitudes beyond the globe wrap onto it. Alias: `ST_GeographyFromText`.

<SqlLogicTest id="reference/sql/functions/geometry/st_geogfromtext" />

#### `ST_GeogFromWKB(wkb)` {#st_geogfromwkb-function}

Creates a [`GEOGRAPHY`](../types/geography.md) from Well-Known Binary (WKB), as `ST_GeogFromText` does from WKT.

<SqlLogicTest id="reference/sql/functions/geometry/st_geogfromwkb" />

#### `ST_AsWKT(geom)` {#st_aswkt-function}

Returns the Well-Known Text (WKT) representation of the geometry. Alias: `ST_AsText`.

<SqlLogicTest id="reference/sql/functions/geometry/st_aswkt" />

#### `ST_AsWKB(geom)` {#st_aswkb-function}

Returns the Well-Known Binary (WKB) representation of the geometry. Alias: `ST_AsBinary`.

<SqlLogicTest id="reference/sql/functions/geometry/st_aswkb" />

<a id="st_ashexwkb-function"></a>

#### `ST_AsHEXEWKB(geom)` {#st_ashexewkb-function}

Returns the EWKB representation of the geometry, WKB with the SRID in it, as a hexadecimal string.

<SqlLogicTest id="reference/sql/functions/geometry/st_ashexewkb" />

#### `ST_AsGeoJSON(geom)` {#st_asgeojson-function}

Returns the GeoJSON representation of the geometry.

<SqlLogicTest id="reference/sql/functions/geometry/st_asgeojson" />

#### `ST_AsSVG(geom[, rel, maxdecimaldigits])` {#st_assvg-function}

Returns the geometry as SVG path data, with absolute coordinates or, when `rel` is 1, relative ones, and at most `maxdecimaldigits` digits after the decimal point, 15 by default. A point becomes the `cx` and `cy` attributes, or `x` and `y` when `rel` is 1. Y is negated, because it grows downwards in SVG.

<SqlLogicTest id="reference/sql/functions/geometry/st_assvg" />

## Accessing Properties

| Name | Description | Aliases |
| :--- | :---------- | :------ |
| [`ST_GeometryType(geom)`](#st_geometrytype-function) | Returns the geometry type | |
| [`ST_Dimension(geom)`](#st_dimension-function) | Returns the topological dimension (0, 1 or 2) | |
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
| [`ST_NPoints(geom)`](#st_npoints-function) | Returns the number of vertices | `ST_NumPoints` |
| [`ST_NumGeometries(geom)`](#st_numgeometries-function) | Returns the number of geometries in a collection | |
| [`ST_NumInteriorRings(geom)`](#st_numinteriorrings-function) | Returns the number of interior rings of a polygon | |
| [`ST_ExteriorRing(geom)`](#st_exteriorring-function) | Returns the exterior ring of a polygon | |
| [`ST_InteriorRingN(geom, n)`](#st_interiorringn-function) | Returns the nth interior ring of a polygon | |
| [`ST_PointN(geom, index)`](#st_pointn-function) | Returns the nth vertex of a line | |
| [`ST_StartPoint(geom)`](#st_startpoint-function) | Returns the first vertex of a line | |
| [`ST_EndPoint(geom)`](#st_endpoint-function) | Returns the last vertex of a line | |
| [`ST_Dump(geom)`](#st_dump-function) | Expands a collection into its parts with their paths | |
| [`ST_CollectionExtract(geom[, type])`](#st_collectionextract-function) | Extracts the elements of one dimension from a collection | |
| [`ST_HasZ(geom)`](#st_hasz-function) | Reports whether the geometry carries Z coordinates | |
| [`ST_HasM(geom)`](#st_hasm-function) | Reports whether the geometry carries M coordinates | |
| [`ST_ZMFlag(geom)`](#st_zmflag-function) | Returns a code for the coordinate dimensions | |
| [`ST_Extent(geom)`](#st_extent-function) | Returns the bounding box of the geometry | |

#### `ST_GeometryType(geom)` {#st_geometrytype-function}

Returns the geometry type, such as `POINT` or `LINESTRING`.

<SqlLogicTest id="reference/sql/functions/geometry/st_geometrytype" />

#### `ST_Dimension(geom)` {#st_dimension-function}

Returns the topological dimension: `0` for points, `1` for lines, `2` for areas.

<SqlLogicTest id="reference/sql/functions/geometry/st_dimension" />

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

Returns the smallest Z of the geometry's extent.

#### `ST_ZMax(geom)` {#st_zmax-function}

Returns the largest Z of the geometry's extent.

#### `ST_NPoints(geom)` {#st_npoints-function}

Returns the number of vertices in the geometry. Alias: `ST_NumPoints`.

<SqlLogicTest id="reference/sql/functions/geometry/st_npoints" />

#### `ST_NumGeometries(geom)` {#st_numgeometries-function}

Returns the number of geometries in a collection. A single geometry counts as one.

<SqlLogicTest id="reference/sql/functions/geometry/st_numgeometries" />

#### `ST_NumInteriorRings(geom)` {#st_numinteriorrings-function}

Returns the number of interior rings (holes) of a polygon.

<SqlLogicTest id="reference/sql/functions/geometry/st_numinteriorrings" />

#### `ST_ExteriorRing(geom)` {#st_exteriorring-function}

Returns the exterior ring (the shell) of a polygon as a line.

<SqlLogicTest id="reference/sql/functions/geometry/st_exteriorring" />

#### `ST_InteriorRingN(geom, n)` {#st_interiorringn-function}

Returns the nth interior ring of a polygon as a line. Rings are numbered from 1.

<SqlLogicTest id="reference/sql/functions/geometry/st_interiorringn" />

#### `ST_PointN(geom, index)` {#st_pointn-function}

Returns the nth vertex of a line. Vertices are numbered from 1.

<SqlLogicTest id="reference/sql/functions/geometry/st_pointn" />

#### `ST_StartPoint(geom)` {#st_startpoint-function}

Returns the first vertex of a line. The example also shows `ST_EndPoint`.

<SqlLogicTest id="reference/sql/functions/geometry/st_startpoint" />

#### `ST_EndPoint(geom)` {#st_endpoint-function}

Returns the last vertex of a line. See the `ST_StartPoint` example.

#### `ST_Dump(geom)` {#st_dump-function}

Expands a collection into a list of its parts, each with the path that locates it. There is no `ST_GeometryN` in SereneDB, so this is how an individual part is reached.

<SqlLogicTest id="reference/sql/functions/geometry/st_dump" />

#### `ST_CollectionExtract(geom[, type])` {#st_collectionextract-function}

Extracts the elements of one dimension from a collection, as a multi-geometry: `1` for points, `2` for lines, `3` for polygons. Without `type`, the highest dimension present is used.

<SqlLogicTest id="reference/sql/functions/geometry/st_collectionextract" />

#### `ST_HasZ(geom)` {#st_hasz-function}

Reports whether the geometry carries Z coordinates. The example shows `ST_HasM` and `ST_ZMFlag` too.

<SqlLogicTest id="reference/sql/functions/geometry/st_haszm" />

#### `ST_HasM(geom)` {#st_hasm-function}

Reports whether the geometry carries M coordinates. See the `ST_HasZ` example.

#### `ST_ZMFlag(geom)` {#st_zmflag-function}

Returns a code for the coordinate dimensions of the geometry: `0` for XY, `1` for XYM, `2` for XYZ, `3` for XYZM. See the `ST_HasZ` example.

#### `ST_Extent(geom)` {#st_extent-function}

Returns the bounding box of the geometry, or `NULL` when it has none: the geometry is empty, or all its X or all its Y coordinates are `nan`.

<SqlLogicTest id="reference/sql/functions/geometry/st_extent" />

## Measuring Geometries

These functions work in the geometry's own coordinate units. For measurements on the earth, see [Spheroidal Measurements](#spheroidal-measurements).

| Name | Description |
| :--- | :---------- |
| [`ST_Area(geom)`](#st_area-function) | Returns the area of the geometry |
| [`ST_Length(geom)`](#st_length-function) | Returns the length of the geometry |
| [`ST_Perimeter(geom)`](#st_perimeter-function) | Returns the perimeter of the geometry |
| [`ST_Distance(geom1, geom2)`](#st_distance-function) | Returns the shortest distance between two geometries |
| [`ST_Azimuth(origin, target)`](#st_azimuth-function) | Returns the bearing from one point to another, in radians |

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

Returns the shortest distance between two geometries. Geometries that intersect are zero apart.

<SqlLogicTest id="reference/sql/functions/geometry/st_distance" />

#### `ST_Azimuth(origin, target)` {#st_azimuth-function}

Returns the bearing from the point `origin` to the point `target`, in radians clockwise from north.

<SqlLogicTest id="reference/sql/functions/geometry/st_azimuth" />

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
| [`ST_DWithin(geom1, geom2, distance)`](#st_dwithin-function) | Returns true if the geometries are within a given distance | |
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

#### `ST_DWithin(geom1, geom2, distance)` {#st_dwithin-function}

Returns true if the geometries are within `distance` of one another.

<SqlLogicTest id="reference/sql/functions/geometry/st_dwithin" />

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

Reports whether a line starts and ends at the same point. The example shows `ST_IsRing` and `ST_IsSimple` too.

<SqlLogicTest id="reference/sql/functions/geometry/st_isclosed" />

#### `ST_IsRing(geom)` {#st_isring-function}

Reports whether a line is closed and simple. Anything but a line is an error. See the `ST_IsClosed` example.

#### `ST_IsSimple(geom)` {#st_issimple-function}

Reports whether a geometry doesn't pass a point twice: a line may touch itself, or another line of the same geometry, only with its ends, and a `MULTIPOINT` has no point twice. See the `ST_IsClosed` example.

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
| [`ST_Simplify(geom, tolerance[, preservecollapsed])`](#st_simplify-function) | Removes vertices that fall within a tolerance |
| [`ST_SimplifyPreserveTopology(geom, tolerance)`](#st_simplifypreservetopology-function) | Removes vertices and keeps a valid geometry valid |
| [`ST_Centroid(geom)`](#st_centroid-function) | Returns the centre of mass of the geometry |
| [`ST_Envelope(geom)`](#st_envelope-function) | Returns the bounding box as a polygon |
| [`ST_Boundary(geom)`](#st_boundary-function) | Returns the boundary of the geometry |
| [`ST_PointOnSurface(geom)`](#st_pointonsurface-function) | Returns a point guaranteed to lie on the geometry |
| [`ST_ClosestPoint(geom1, geom2)`](#st_closestpoint-function) | Returns the point of the first geometry closest to the second |
| [`ST_ShortestLine(geom1, geom2)`](#st_shortestline-function) | Returns the shortest line between two geometries |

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

As an aggregate, returns the combination of all geometries of a group, such as the area of a district from its parcels. `NULL`s are skipped. `ST_Union(geoms)` does the same for a list, and `ST_MemUnion` is another name for the aggregate. [`ST_Collect`](#st_collect-function) only puts the geometries together, which is faster.

<SqlLogicTest id="reference/sql/functions/geometry/st_union_aggregate" />

#### `ST_UnaryUnion(geom[, gridsize])` {#st_unaryunion-function}

Merges the parts of one geometry as `ST_Union` merges several: overlapping polygons become one, lines are split where they cross, and repeated points are dropped.

<SqlLogicTest id="reference/sql/functions/geometry/st_unaryunion" />

#### `ST_Difference(geom1, geom2[, gridsize])` {#st_difference-function}

Returns the part of the first geometry that is not in the second.

<SqlLogicTest id="reference/sql/functions/geometry/st_difference" />

#### `ST_SymDifference(geom1, geom2[, gridsize])` {#st_symdifference-function}

Returns the parts that belong to exactly one of the geometries.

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
| `side` | `left` or `right` for only one side of a line, `both` for both. Points and polygons ignore it | `both` |

<SqlLogicTest id="reference/sql/functions/geometry/st_buffer_options" />

The result has no Z or M coordinates.

#### `ST_OffsetCurve(line, distance[, params])` {#st_offsetcurve-function}

Returns the line at `distance` from a line: on its left for a positive distance, on its right for a negative one. Where the line has no room for it, as in a narrow bend, the result has gaps or is empty. `params` takes `quad_segs`, `join` and `mitre_limit` as [`ST_Buffer`](#st_buffer-function) does. Anything but lines is an error.

<SqlLogicTest id="reference/sql/functions/geometry/st_offsetcurve" />

#### `ST_ConvexHull(geom)` {#st_convexhull-function}

Returns the smallest convex geometry that encloses the input. The hull of points in a row is a line, and that of one point the point.

<SqlLogicTest id="reference/sql/functions/geometry/st_convexhull" />

#### `ST_Simplify(geom, tolerance[, preservecollapsed])` {#st_simplify-function}

Removes the vertices that lie within `tolerance` of the line without them, using the Douglas-Peucker algorithm. Lines and rings that become too short to be one are dropped, and a geometry of which nothing is left gives `NULL`; with `preservecollapsed`, they keep their smallest form instead. Every line and ring is simplified by itself, so the result may cross itself, and borders that two polygons share may come apart. [`ST_SimplifyPreserveTopology`](#st_simplifypreservetopology-function) avoids the first.

<SqlLogicTest id="reference/sql/functions/geometry/st_simplify" />

#### `ST_SimplifyPreserveTopology(geom, tolerance)` {#st_simplifypreservetopology-function}

Removes vertices as `ST_Simplify` does, but none whose removal would make the lines and rings of the geometry cross each other, change sides or collapse. A valid geometry stays valid.

<SqlLogicTest id="reference/sql/functions/geometry/st_simplifypreservetopology" />

#### `ST_Centroid(geom)` {#st_centroid-function}

Returns the centre of mass of the geometry, which is not necessarily on the geometry itself. For a point that is, use `ST_PointOnSurface`. A geometry without area is weighed by the length of its lines and rings, and one without length by its points: the centroid of `LINESTRING(3 3, 3 3)` is `POINT (3 3)`.

<SqlLogicTest id="reference/sql/functions/geometry/st_centroid" />

#### `ST_Envelope(geom)` {#st_envelope-function}

Returns the bounding box of the geometry as a polygon, without Z and M. `ST_Extent` returns the same bounds as a box value instead.

<SqlLogicTest id="reference/sql/functions/geometry/st_envelope" />

#### `ST_Boundary(geom)` {#st_boundary-function}

Returns the boundary of the geometry: the rings of a polygon, the endpoints of a line. A point, a closed line and an empty geometry have none, so the result is empty. The boundary of a `GEOMETRYCOLLECTION` is that of each of its elements.

<SqlLogicTest id="reference/sql/functions/geometry/st_boundary" />

#### `ST_PointOnSurface(geom)` {#st_pointonsurface-function}

Returns a point guaranteed to lie on the geometry, the same point PostGIS returns: for polygons, the middle of the widest stretch of a horizontal line across them; for lines, the vertex nearest their centroid, preferring vertices other than endpoints; for points, the point nearest their centroid. The point of a line has its Z coordinate, the one in a polygon has none.

<SqlLogicTest id="reference/sql/functions/geometry/st_pointonsurface" />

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
| [`ST_Normalize(geom)`](#st_normalize-function) | Rewrites the geometry into a canonical form | |
| [`ST_FlipCoordinates(geom)`](#st_flipcoordinates-function) | Swaps the X and Y of every vertex | |
| [`ST_Force2D(geom)`](#st_force2d-function) | Drops the Z and M dimensions | |
| [`ST_RemoveRepeatedPoints(geom)`](#st_removerepeatedpoints-function) | Removes consecutive duplicate vertices, and every repeated point of a `MULTIPOINT` | |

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

Rotates the geometry counterclockwise around the Z axis, which is the plain rotation of a two dimensional geometry about the origin. Alias: `ST_Rotate`.

<SqlLogicTest id="reference/sql/functions/geometry/st_rotate" />

#### `ST_RotateX(geom, radians)` {#st_rotatex-function}

Rotates the geometry around the X axis. The example shows all three axes.

<SqlLogicTest id="reference/sql/functions/geometry/st_rotate_axes" />

#### `ST_RotateY(geom, radians)` {#st_rotatey-function}

Rotates the geometry around the Y axis. See the `ST_RotateX` example.

#### `ST_Expand(geom, distance)` {#st_expand-function}

Returns the bounding box of the geometry grown by `distance` in every direction.

<SqlLogicTest id="reference/sql/functions/geometry/st_expand" />

#### `ST_Reverse(geom)` {#st_reverse-function}

Reverses the vertex order of the geometry.

<SqlLogicTest id="reference/sql/functions/geometry/st_reverse" />

#### `ST_Normalize(geom)` {#st_normalize-function}

Rewrites the geometry into the canonical form PostGIS uses, so that geometries differing only in where their rings start, in their direction or in the order of their parts become identical: every ring starts at its smallest point (by X, then Y), shells and closed lines run clockwise and holes counter-clockwise, an open line starts at its smaller end, and holes and the parts of a multi-geometry are sorted in descending order.

<SqlLogicTest id="reference/sql/functions/geometry/st_normalize" />

#### `ST_FlipCoordinates(geom)` {#st_flipcoordinates-function}

Swaps the X and Y of every vertex. Useful for data stored in latitude/longitude order.

<SqlLogicTest id="reference/sql/functions/geometry/st_flipcoordinates" />

#### `ST_Force2D(geom)` {#st_force2d-function}

Drops the Z and M dimensions from the geometry.

<SqlLogicTest id="reference/sql/functions/geometry/st_force2d" />

#### `ST_RemoveRepeatedPoints(geom)` {#st_removerepeatedpoints-function}

Removes consecutive duplicate vertices. From a `MULTIPOINT`, every repeated point is removed, consecutive or not, and the others are returned in the order of their coordinates, as in PostGIS; one without repeated points keeps its order.

<SqlLogicTest id="reference/sql/functions/geometry/st_removerepeatedpoints" />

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

Splits a geometry into parts of at most `maxvertices` vertices each, 256 by default and at least 5, and returns a row for each. Searches and joins on many small parts are faster than on a few large geometries, whose bounding boxes cover much that isn't in them. `gridsize` rounds the parts as [`ST_ReducePrecision`](#st_reduceprecision-function) does.

<SqlLogicTest id="reference/sql/functions/geometry/st_subdivide" />

## Linear Referencing

| Name | Description |
| :--- | :---------- |
| [`ST_LineInterpolatePoint(line, fraction)`](#st_lineinterpolatepoint-function) | Returns the point at a fraction along a line |
| [`ST_LineInterpolatePoints(line, fraction, repeat)`](#st_lineinterpolatepoints-function) | Returns the points at a repeating fraction along a line |
| [`ST_LineSubstring(line, start_fraction, end_fraction)`](#st_linesubstring-function) | Returns the part of a line between two fractions |
| [`ST_LineLocatePoint(line, point)`](#st_linelocatepoint-function) | Returns the fraction along a line closest to a point |
| [`ST_LocateAlong(line, measure[, offset])`](#st_locatealong-function) | Returns the positions on a measured line at a measure |
| [`ST_LocateBetween(line, start_measure, end_measure[, offset])`](#st_locatebetween-function) | Returns the part of a measured line between two measures |
| [`ST_InterpolatePoint(line, point)`](#st_interpolatepoint-function) | Returns the measure of a line at the position closest to a point |

#### `ST_LineInterpolatePoint(line, fraction)` {#st_lineinterpolatepoint-function}

Returns the point at `fraction` along a line, where the fraction runs from `0` at the start to `1` at the end.

<SqlLogicTest id="reference/sql/functions/geometry/st_lineinterpolatepoint" />

#### `ST_LineInterpolatePoints(line, fraction, repeat)` {#st_lineinterpolatepoints-function}

Returns the point at `fraction` along a line and, when `repeat` is true, another point at every further multiple of `fraction`, as a `MULTIPOINT`.

#### `ST_LineSubstring(line, start_fraction, end_fraction)` {#st_linesubstring-function}

Returns the part of a line between two fractions of its length.

<SqlLogicTest id="reference/sql/functions/geometry/st_linesubstring" />

#### `ST_LineLocatePoint(line, point)` {#st_linelocatepoint-function}

Returns the fraction along a line at which it passes closest to the given point.

<SqlLogicTest id="reference/sql/functions/geometry/st_linelocatepoint" />

#### `ST_LocateAlong(line, measure[, offset])` {#st_locatealong-function}

Returns the positions on a line carrying M values where the measure equals `measure`. A positive `offset` moves the result that far to the left of the line's direction, a negative one to the right.

<SqlLogicTest id="reference/sql/functions/geometry/st_locatealong" />

#### `ST_LocateBetween(line, start_measure, end_measure[, offset])` {#st_locatebetween-function}

Returns the part of a line carrying M values that falls between two measures. A line that passes through the range more than once gives a `MULTILINESTRING`. Where the line only touches the range the result is a point, and lines and points together are a `GEOMETRYCOLLECTION`. `offset` works as in `ST_LocateAlong`.

<SqlLogicTest id="reference/sql/functions/geometry/st_locatebetween" />

#### `ST_InterpolatePoint(line, point)` {#st_interpolatepoint-function}

Returns the M value of a line at the position closest to `point`. It is the inverse of `ST_LocateAlong`.

## Coordinate Reference Systems

SereneDB attaches the coordinate reference system to the `GEOMETRY` type itself rather than storing an SRID number alongside each value, so `ST_SRID` and `ST_SetSRID` do not exist. `ST_CRS` and `ST_SetCRS` take their place, and identifiers are strings such as `OGC:CRS84`.

A CRS is a label that SereneDB tracks and checks. It does not reproject: there is no `ST_Transform`, because reprojection needs a database of coordinate-system definitions that SereneDB does not ship. Convert coordinates before loading them, and use `ST_SetCRS` to record which system the result is in. Measuring on the WGS84 ellipsoid needs no such database and is supported, see [Spheroidal Measurements](#spheroidal-measurements).

| Name | Description |
| :--- | :---------- |
| [`ST_CRS(geom)`](#st_crs-function) | Returns the CRS identifier of the geometry |
| [`ST_SetCRS(geom, crs)`](#st_setcrs-function) | Sets the CRS identifier of the geometry |

#### `ST_CRS(geom)` {#st_crs-function}

Returns the Coordinate Reference System (CRS) identifier of the geometry, and `NULL` when its type names none. A `GEOGRAPHY` whose type names none is in `OGC:CRS84`.

<SqlLogicTest id="reference/sql/functions/geometry/st_crs" />

#### `ST_SetCRS(geom, crs)` {#st_setcrs-function}

Sets the Coordinate Reference System (CRS) identifier of the geometry. The coordinates are left as they are; only the label changes.

<SqlLogicTest id="reference/sql/functions/geometry/st_setcrs" />

## Spheroidal Measurements

The functions of this section measure on the earth rather than in the coordinate plane, and return meters. `X` is the longitude and `Y` the latitude.

`ST_Area`, `ST_Length`, `ST_Perimeter`, `ST_Distance` and `ST_DWithin` of a [`GEOGRAPHY`](../types/geography.md) use the ellipsoid of its coordinate reference system, WGS 84 by default. Their last argument, `use_spheroid`, takes a sphere instead when it is `false`, which is faster and less accurate. `ST_DistanceSphere` measures between geometries of longitudes and latitudes on that sphere.

| Name | Description |
| :--- | :---------- |
| [`ST_DistanceSphere(geom1, geom2)`](#st_distancesphere-function) | Returns the great-circle distance between two geometries |
| [`ST_Length(geog[, use_spheroid])`](#st_length_geography-function) | Returns the length of the lines of a geography |
| [`ST_Area(geog[, use_spheroid])`](#st_area_geography-function) | Returns the area of a geography |
| [`ST_Perimeter(geog[, use_spheroid])`](#st_perimeter_geography-function) | Returns the perimeter of the polygons of a geography |

<a id="st_distance_sphere-function"></a>

#### `ST_DistanceSphere(geom1, geom2)` {#st_distancesphere-function}

Returns the great-circle distance between two geometries in meters, treating the earth as a sphere. The example measures one degree along the equator.

<SqlLogicTest id="reference/sql/functions/geometry/st_distancesphere" />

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
| `feature_id_name` | An integer column with the ids of the features. A `NULL` or negative one leaves the feature without an id | no ids |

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
| `ST_ConcaveHull` | `ST_ConvexHull` |
| `ST_MaximumInscribedCircle` | `ST_PointOnSurface` for a point known to be inside |
| `ST_VoronoiPolygons`, `ST_DelaunayTriangles` | -- |
| `ST_OrientedEnvelope` | `ST_Envelope`, which is axis-aligned |
| `ST_Transform` | -- |

### Functions with other results

-   **`ST_MakeValid`** reports an option it doesn't know, which PostGIS ignores. A `MULTILINESTRING` that has a line without length loses only that line, and its other lines aren't split.
-   **`ST_IsValidReason` and `ST_IsValidDetail`** give the place of the problem with `flags` too.
-   **`ST_Buffer`** applies `side` to lines only, where PostGIS changes polygons too, and keeps every part of a `GEOMETRYCOLLECTION`. `ST_OffsetCurve` of a closed line is closed.
-   **`ST_Split`** returns the parts of a line in their order along it, and splits it every time it passes the point.
-   **`ST_Subdivide`** cuts at vertices where it can and puts a point into one part only, so its parts differ.
-   **`ST_Snap`** gives a vertex it adds the height and measure the edge has there when `reference` has no Z.
-   **M coordinates** are kept by the functions that only remove, reorder or shift vertices, such as `ST_Simplify`, `ST_SimplifyPreserveTopology`, `ST_Normalize` and `ST_Snap`.
-   **`ST_Intersection(geom)`** as an aggregate has no counterpart in PostGIS.
-   **`ST_AsMVTGeom`** keeps small and thin polygons that still cover a cell, and rounds the vertices on the edge of the buffer to the nearest cell. The result has no Z and M.
-   **`ST_AsMVT`** makes properties of the keys of `JSON` too, not only of `JSONB`, and leaves out rows with an empty geometry.
