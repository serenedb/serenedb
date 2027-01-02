---
redirect_from:
    - /docs/sql/data_types/geometry
title: "GEOMETRY type: store spatial shapes"
sidebar_label: Geometry
description: "Store spatial shapes in GEOMETRY columns. Cast them from WKT or WKB, keep Z and M coordinates, and set a coordinate reference system such as OGC:CRS84."
split: headings
sidebar_position: 13
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

| Name       | Description       |
| :--------- | :---------------- |
| `GEOMETRY` | Geospatial entity |

A `GEOMETRY` value holds a shape, such as a point, a line or a polygon, for the spatial functions to work on.

## Types of Geometries

The `GEOMETRY` type follows the data model of the [Simple Features](https://en.wikipedia.org/wiki/Simple_Features) standard, which most GIS software and spatial databases share. A `GEOMETRY` value is one of seven kinds of shape:

| Geometry Type          | Description                                                                                                                                                                                  |
| :--------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Point**              | One location, given by its coordinates, such as a longitude and a latitude.                                                                                                                  |
| **LineString**         | Points joined in order by straight segments, such as a path or a route.                                                                                                                      |
| **Polygon**            | An area bounded by closed rings of points, such as the border of a country or the outline of a building. The first ring is the outer boundary, the "shell"; each further "interior" ring cuts a hole. |
| **MultiPoint**         | Several points.                                                                                                                                                                              |
| **MultiLineString**    | Several LineStrings.                                                                                                                                                                         |
| **MultiPolygon**       | Several Polygons.                                                                                                                                                                            |
| **GeometryCollection** | Geometries of different types in one value, such as points mixed with lines and polygons. A collection can also hold other geometry collections.                                             |

As text, a geometry is written in the [Well-Known Text (WKT)](https://en.wikipedia.org/wiki/Well-known_text_representation_of_geometry) format. A WKT string casts to `GEOMETRY` and back, so a string literal in a statement can give a geometry. Casts, `COPY`, query parameters and strings in JSON read the same WKT as [`ST_GeomFromText`](../functions/geometry.md#st_geomfromtext-function), in any letter case. An `SRID=4326;` in front of the text names the [coordinate reference system](#coordinate-reference-systems). The spatial functions take such a text in place of a geometry too. This table holds one geometry of each of the seven types:

<SqlLogicTest id="reference/sql/types/geometry/example_001" />

A text that starts with `{` is read as [GeoJSON](../functions/geometry.md#st_geomfromgeojson-function), and a cast to `JSON` writes it:

<SqlLogicTest id="reference/sql/types/geometry/geojson_text" />

A geometry also casts to and from `BLOB` (`bytea`) in the [Well-Known Binary (WKB)](https://en.wikipedia.org/wiki/Well-known_text_representation_of_geometry#Well-known_binary) format. A `BLOB` that isn't valid WKB fails to cast to `GEOMETRY`. That includes WKB whose parts have different dimensions, and WKB with a part that its type can't hold, such as a line in a `MULTIPOINT`.

<SqlLogicTest id="reference/sql/types/geometry/example_013" />

The cast to `BLOB` writes EWKB, the form PostGIS sends. It has the SRID of the geometry and marks `Z` and `M` coordinates with flag bits in the type code. The ISO WKB of [`ST_AsWKB`](../functions/geometry.md#st_aswkb-function) has no SRID and adds 1000, 2000 or 3000 to the type code instead. For two-dimensional geometries without an SRID, both are the same.

A PostgreSQL client gets geometries as hexadecimal EWKB, both in query results as text and in the output of `COPY`. A string with hexadecimal WKB in either form casts to `GEOMETRY` as WKT does, so `COPY ... FROM` loads what `COPY ... TO` wrote. In an array literal `{...}`, colons separate the elements, because WKT uses commas:

<SqlLogicTest id="reference/sql/types/geometry/hex_wkb" />

## Multi-Dimensional Geometries

Most shapes have two dimensions, such as `X` and `Y`, or `longitude` and `latitude`. A `GEOMETRY` value can also have vertices with a third coordinate, `Z` for elevation or `M` for a "measure", or with both. In WKT, `Z`, `M` or `ZM` after the type says which; in a text without them, three coordinates are `X`, `Y` and `Z`, four are `X`, `Y`, `Z` and `M`, and `EMPTY` counts as two.

Every vertex of a `GEOMETRY` value has the same dimensions: when one vertex has `X`, `Y` and `Z`, all the other vertices of that geometry have `X`, `Y` and `Z` too. One geometry can't mix 2D and 3D vertices. The same holds for the parts of a collection, such as a `MULTIPOINT` or a `GEOMETRYCOLLECTION`: all of them have the same vertex dimensions.

Spatial functions work with `X` and `Y`, and ignore `Z` and `M` unless the function is about them, such as `ST_Z`. The extra coordinates are still stored, and can be read back.

Here a table holds a point with each set of dimensions, from 2D up to 4D (`ZM`), and a collection that mixes dimensions fails:

<SqlLogicTest id="reference/sql/types/geometry/example_002" />

## Columns for One Type of Geometry

`GEOMETRY(type)` limits a column to one type of geometry, and `GEOMETRY(type, srid)` also sets its [coordinate reference system](#coordinate-reference-systems). The type is `Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString`, `MultiPolygon` or `GeometryCollection`, in any letter case, or `Geometry` for all of them. With `Z`, `M` or `ZM` at its end, as in `PointZ`, the column takes only geometries with these coordinates, and without them only two-dimensional ones. Anything else is an error, and so is a geometry with the SRID of another system:

<SqlLogicTest id="reference/sql/types/geometry/typed_columns" />

`ALTER TABLE` limits an existing column, and fails when one of its values doesn't fit:

<SqlLogicTest id="reference/sql/types/geometry/alter_to_typed_column" />

The views `geometry_columns` and `geography_columns` list the columns of all tables that hold shapes.

## Casts to Other Shape Types

The [boxes](../functions/geometry.md#boxes) `BOX2D` and `BOX3D` hold the bounding box of a geometry, and a cast to one returns it. The PostgreSQL types `POINT`, `PATH` and `POLYGON` cast to a geometry and back. A `PATH` takes a line, and a `POLYGON` only the outer ring of a polygon. A closed `PATH` becomes the line through its points, without the edge back to the first one. An empty geometry becomes `NULL`:

<SqlLogicTest id="reference/sql/types/geometry/postgresql_shapes" />

## Empty Geometries

A geometry can be "empty", such as `POINT EMPTY`, `LINESTRING EMPTY` or `MULTIPOLYGON EMPTY`: it has no vertices. An empty geometry is still a valid geometry, and spatial operations accept it. It is most often the result of an operation with no shape to return, such as the intersection of two geometries that don't overlap.

## Values of Coordinates

A coordinate can be any `DOUBLE`, `NaN` and infinity included. Functions that test and measure geometries take all of them. Functions that compute new shapes from the edges of others, such as `ST_Union` and `ST_Buffer`, fail when a coordinate isn't finite or is larger than 1e75.

## Geometry Storage

### Shredding

A `GEOMETRY` column stores the coordinates of a row group as `DOUBLE` columns. Such a row group usually takes less space on disk than the same geometries in WKB, and reads back the same values. The layout depends on the geometry type, where a point is `STRUCT(x DOUBLE, y DOUBLE)`, with `z` and `m` when the geometries have them:

| Geometry Type                | Layout                              |
| :--------------------------- | :---------------------------------- |
| `POINT`                      | a point                             |
| `LINESTRING`, `MULTIPOINT`   | a list of points                    |
| `POLYGON`, `MULTILINESTRING` | a list of lists of points           |
| `MULTIPOLYGON`               | a list of lists of lists of points  |

A row group that mixes geometry types or vertex dimensions takes the deepest of their layouts, with every coordinate that any of its geometries has, and a `UTINYINT` column beside it holds the type of each geometry. A `GEOMETRYCOLLECTION` stays in WKB beside the other geometries of its row group.

A query reads only the coordinates its functions need: `ST_X(geom)` reads the `x` column alone, `ST_Area(geom)` reads `x` and `y`, and `ST_NPoints(geom)` or `ST_GeometryType(geom)` read none. `EXPLAIN` shows them behind the name of the column, as in `geom (x, y)`.

A row group keeps all of its geometries in WKB when it holds nothing but geometry collections, repeats its geometries so that each appears at least twice on average (`NULL` counts as a geometry here), or is small: its geometries together have fewer corners than about the `geometry_minimum_shredding_size` setting, 30,000 by default. Set it to `0` to shred row groups of any size, or to `-1` to write every row group in WKB:

<SqlLogicTest id="reference/sql/types/geometry/example_003" />

The setting applies when a row group is written to disk: when the table's data is flushed, and again when compaction merges segments, so rows inserted in small batches are shredded once compaction collects them into large enough row groups. Compaction copies a full row group without deleted rows as it is, so such a row group keeps its layout when the setting changes. `pragma_storage_info` shows the `DOUBLE` columns of shredded row groups:

<SqlLogicTest id="reference/sql/types/geometry/example_004" />

### Geometry Statistics

SereneDB keeps statistics on a `GEOMETRY` column: the bounding box of its geometries, with the range of `Z` and `M` when the geometries have them, and whether the column holds `NULL`s and empty geometries. The `stats()` function returns them:

<SqlLogicTest id="reference/sql/types/geometry/example_005" />

A `nan` coordinate leaves that axis of the bounding box unbounded: `stats()` shows it as `-Infinity` to `Infinity`.

A `WHERE` clause that tests the column against a constant geometry uses the bounding boxes to skip the parts of the table that can't match. Along an unbounded axis nothing is skipped. This works for every predicate, operator and distance that [an index on shapes](../../../search/geospatial-search.md#spatial-predicates) answers, with the column as either argument, such as `ST_Contains(area, geom)`, `geom && area` and `ST_Distance(geom, point) < 5`, and for a comparison of one coordinate with a constant, such as `ST_X(geom) > 5` or `ST_YMax(geom) < 2`. A condition on another computed value, such as `ST_Area(geom) > 5`, reads the whole table. `EXPLAIN ANALYZE` shows how many segments of the table a scan read.

## Coordinate Reference Systems

For SereneDB, coordinates lie in a flat, Cartesian plane: the distance between two points given in longitude and latitude comes out in degrees. Most spatial data, however, comes with a **Coordinate Reference System** (CRS), which defines where its coordinates lie on the surface of the Earth.

A CRS relates the coordinates of a geometry to a reference system such as WGS 84. Most CRSs are either geographic, such as WGS 84 with its latitude and longitude, or projected, such as UTM with linear units like meters.

Keep track of the CRS of each dataset you work with. A spatial operation on geometries in different CRSs, without converting them first, most likely gives wrong results.

### How are Coordinate Reference Systems Stored in SereneDB?

To prevent such mistakes, a `GEOMETRY` column can carry a CRS. It is a parameter of the type, given as a CRS "identifier": a column of type `GEOMETRY('OGC:CRS84')` holds geometries in the "OGC CRS84" coordinate reference system.

A CRS identifier is always a string. `OGC:CRS84` stands for a common geographic CRS that covers the whole globe, with the longitude in `X` and the latitude in `Y`.

The identifiers `EPSG:<number>` and `ESRI:<number>` name the systems of these two registries, such as `EPSG:4326` and `EPSG:3857`. The number is the SRID. SereneDB knows the more than 10,000 systems of both registries with their definitions, and those of OGC with longitude and latitude: `OGC:CRS84`, `OGC:CRS83` and `OGC:CRS27`. A geographic system keeps the longitude in `X` and the latitude in `Y`, whatever order the registry gives its axes. A number that neither registry has is kept as it is.

An SRID stands for the same identifier: `'SRID=3857;POINT(1 2)'`, [`ST_SetSRID(geom, 3857)`](../functions/geometry.md#coordinate-reference-systems) and `GEOMETRY('EPSG:3857')` give the same type, `GEOMETRY(Geometry, 3857)` is the same for two-dimensional geometries, and `ST_SRID` returns the number. A PostgreSQL client sees both types as `geometry(Geometry,3857)`, the only name PostGIS has for them, also when the column takes `Z` and `M` coordinates: give it its own type, `GEOMETRY('EPSG:3857')`, in a table made from such a name. The SRID of a query parameter counts too, whether it is a parameter of its own or stands in the text of one. The shapes of an array share one system, so an array of texts with different SRIDs is an error. In the rows of a column of text or WKB, which can't all name one type, an SRID is dropped: set it with `ST_SetSRID`.

The [`sdb_coordinate_systems()`](../../system-catalogs/sdb-functions.md#sdb_coordinate_systems) function lists every known CRS with its definition, and so does the view `spatial_ref_sys` with the columns it has in PostGIS:

<SqlLogicTest id="reference/sql/types/geometry/example_006" />

### Coordinate Reference Systems in Files

Parquet files and Iceberg tables name the CRS of each `GEOMETRY` column. A column whose file names none has the type `GEOMETRY('OGC:CRS84')`, because the formats define it so. A column without a CRS is written as one whose CRS is unknown (`"crs": null` in GeoParquet, `srid:0` in Parquet's own type and in Iceberg) and has none when it is read again. In [Arrow files](../../../data/formats/arrow.md#geometry-columns), a column whose metadata names no CRS has none.

### Handling Unknown Coordinate Reference Systems

A `GEOMETRY` type can name a known CRS or one by its `EPSG` or `ESRI` number. Another identifier fails with an error, whether you write the type yourself or it comes with a geospatial dataset you import:

<SqlLogicTest id="reference/sql/types/geometry/example_007" />

With the setting `ignore_unknown_crs` set to `true`, SereneDB drops an unknown CRS, and the `GEOMETRY` column it creates has no CRS:

<SqlLogicTest id="reference/sql/types/geometry/example_008" />

A `GEOMETRY` type you write yourself can also take a full CRS definition, in WKT or PROJJSON, as its parameter in place of an identifier. When it describes a known CRS, the type gets the identifier of that one, also when the definition spells it as ESRI's software does:

<SqlLogicTest id="reference/sql/types/geometry/definition" />

A definition of a CRS of your own stays in the type as a whole. It has to be WKT 2 or PROJJSON.

SQL has no statement that defines a custom CRS, and a database can't store a custom definition for SereneDB to resolve the identifiers of geometry columns from.

### Working with Geometries in Different Coordinate Reference Systems

With the CRS in the type, SereneDB catches many of the mistakes that come from mixing geometries of different CRSs. Most spatial functions that take several `GEOMETRY` values first check that the values share a CRS, and a value without a CRS goes with any. The `&&` operator compares bounding boxes without this check. In the same way, a `GEOMETRY` value casts implicitly to a `GEOMETRY` type with another CRS only when one of the two has no CRS.

[`ST_Transform`](../functions/geometry.md#st_transform-function) converts the coordinates to another CRS, given by its SRID or as text: an identifier, a name, a PROJ string or a definition in WKT or PROJJSON. The result has the CRS of the SRID:

<SqlLogicTest id="reference/sql/types/geometry/transform" />

The SRID can come from a column, for example to give every point the UTM zone it lies in. The result then has no CRS, because the values of one column share a type. `ST_Transform(geom, from, srid)` takes the CRS of the input as text:

<SqlLogicTest id="reference/sql/types/geometry/transform_rows" />

Systems on different datums, such as WGS 84 and the older national ones, lie up to a few hundred metres apart. `ST_Transform` applies the shift that is the most accurate one at the place of each point. It has no grid files, which describe the difference of two datums point by point, so for some countries its answers are up to a few metres off those of software that has them.

`ST_SetCRS(geom, crs)` gives a geometry without a CRS one, or replaces its CRS and keeps the coordinates as they are. That fits data that is in the right CRS already but carries a wrong CRS or none:

<SqlLogicTest id="reference/sql/types/geometry/example_010" />

A cast to plain `GEOMETRY` keeps the CRS of its source. To drop it, set the SRID to 0 or the CRS to `''`:

<SqlLogicTest id="reference/sql/types/geometry/example_011" />

`ST_CRS(geom)` returns the CRS of a geometry, and `NULL` for a geometry without one:

<SqlLogicTest id="reference/sql/types/geometry/example_012" />

## Indexes

An index of a `GEOMETRY` column finds the shapes near a constant one, for `ST_Intersects`, `ST_DWithin`, `&&` and [more](../../../search/geospatial-search.md#spatial-predicates), and the [nearest ones](../../../search/geospatial-search.md#nearest-rows), for `ORDER BY geom <-> shape LIMIT k`. `CREATE INDEX ON places USING gist (geom)` creates it, see [Geospatial Search](../../../search/geospatial-search.md#creating-a-geospatial-index).

## Functions

-   See [geometry functions](../functions/geometry.md) for the list of built-in geometry functions.
