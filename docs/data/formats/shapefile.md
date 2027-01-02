---
title: Reading Shapefiles
sidebar_label: Shapefile
description: Query ESRI shapefiles by file name or with read_shapefile, with their attributes, Z and M coordinates and coordinate system, and load them into tables.
sidebar_position: 13
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

## Examples

Query a shapefile by its name:

<SqlLogicTest id="data/formats/shapefile/by_name" />

Read it with the `read_shapefile` function and measure on the globe:

<SqlLogicTest id="data/formats/shapefile/read_shapefile" />

Load a shapefile into a new table:

<SqlLogicTest id="data/formats/shapefile/create_table" hideResult />

Load one into an existing table:

<SqlLogicTest id="data/formats/shapefile/copy" hideResult />

## The Files of a Shapefile

A shapefile is several files with the same name and different extensions. Name the `.shp` file, and SereneDB finds the others next to it:

| File | What is in it | When it is missing |
| :--- | :------------ | :----------------- |
| `.shp` | The shapes | The query fails |
| `.shx` | Where each shape starts in the `.shp` file | The query fails |
| `.dbf` | The attributes of each shape, one record per shape | The table has only the `geom` column |
| `.cpg` | The encoding of the text in the `.dbf` file | The text is read as ISO-8859-1 |
| `.prj` | The coordinate system | The geometries have none |

Their extensions are in lower or upper case.

## Reading Shapefiles

`read_shapefile` reads a file, a list of files or the files that match a [glob](../many-files.md#glob-syntax) as one table: a column for each field of the `.dbf` file, and the column `geom` with the shape. A field name that occurs twice gets a suffix, such as `name_1`. Only the parts of the files that a query uses are read: a query without `geom` leaves the `.shp` file alone, and a filter on an attribute is applied before the shapes are read. `read_shapefile` takes these parameters:

| Name                | Description                                                                                                         | Type      | Default                       |
| :------------------ | :------------------------------------------------------------------------------------------------------------------ | :-------- | :---------------------------- |
| `encoding`          | The encoding of text attributes: `utf-8`, `iso-8859-1`, or `blob` to return them as bytes.                          | `VARCHAR` | the `.cpg` file, `iso-8859-1` |
| `filename`          | Whether to add a `filename` column with the file each row comes from.                                               | `BOOL`    | `false`                       |
| `hive_partitioning` | Whether to interpret the path as a [Hive partitioned path](../partitioned-files.md).                                | `BOOL`    | (auto-detected)               |
| `union_by_name`     | Whether to [unify the columns](../many-files.md) of files with different attributes by name, rather than by position. | `BOOL`    | `false`                       |

When the `.cpg` file names another encoding than those two, text attributes are `BLOB`s: pass `encoding` to choose how to read them.

`COPY ... FROM` loads the same columns into a table, with `FORMAT shapefile` or a file name that ends in `.shp`. SereneDB doesn't write shapefiles.

### Shapes

| In the file | In `geom` |
| :---------- | :-------- |
| Point, MultiPoint | `POINT`, `MULTIPOINT` |
| PolyLine | `LINESTRING`, or `MULTILINESTRING` when it has several parts |
| Polygon | `POLYGON`, or `MULTIPOLYGON` when it has several outer rings. A ring that runs clockwise is an outer ring, and the others are holes of the ring around them. Rings that no clockwise ring surrounds are outer rings or holes by how they lie in each other |
| Null | `NULL` |
| MultiPatch | Not supported: the query fails |

Shapes with Z or M coordinates keep them. An M value below `-1e38` stands for a missing one, and a shape without any M value has no M axis.

### Attributes

| Type in the `.dbf` file | SQL type |
| :---------------------- | :------- |
| `C` (text) | `VARCHAR`, or `BLOB` with the encoding `blob` |
| `N`, `F` (numbers) with decimals, or wider than 18 digits | `DOUBLE` |
| `N`, `F` without decimals | `INTEGER` up to 9 digits, `BIGINT` up to 18 |
| `D` (date) | `DATE` |
| `L` (logical) | `BOOLEAN` |

Spaces around a value don't count, and an empty value, a number of asterisks and the date `00000000` are `NULL`. A number may have an exponent, as in `1e5`. Any other value that doesn't fit its type, such as `12.5` in a field without decimals, fails a query that reads the field. A record that is marked as deleted is left out.

The names of the fields have the same encoding as the text.

### Coordinate System

The type of `geom` carries the coordinate system of the `.prj` file, so that it can't be mixed with another one by mistake:

<SqlLogicTest id="data/formats/shapefile/coordinate_system" />

SereneDB compares the definition in the file with the systems of the [EPSG and ESRI registries](../../reference/sql/types/geometry.md#how-are-coordinate-reference-systems-stored-in-serenedb): the projection, its parameters, the datum and the units decide, so the name doesn't have to match. When none of them is the same, `geom` has no coordinate system: set it with [`ST_SetSRID`](../../reference/sql/functions/geometry.md#coordinate-reference-systems).

### Row Numbers

The virtual column `file_row_number` is the position of the shape in its file, starting at 0. A query returns it only when it names it. An [inverted index over a view](../../search/views.md) of `read_shapefile` keys its rows by it, and through it reads the columns it does not store back from the files. When the `.shp` file has changed since, such a query fails and asks for `REINDEX INDEX`. A change of the `.dbf` file alone goes unnoticed: run it then too.

## Metadata

`shapefile_metadata` returns a row for each file, from its header alone: the type and number of its shapes, their bounding box and the EPSG code of the coordinate system.

<SqlLogicTest id="data/formats/shapefile/metadata" />
