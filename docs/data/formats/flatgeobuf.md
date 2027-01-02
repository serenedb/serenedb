---
title: Reading and Writing FlatGeobuf Files
sidebar_label: FlatGeobuf
description: Query FlatGeobuf files by file name or with read_flatgeobuf, find shapes through the spatial index of a file, and write tables to FlatGeobuf with COPY.
sidebar_position: 12
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

FlatGeobuf is a binary format for shapes with attributes. A file may carry a spatial index, so that a query for a small area reads only the part of the file with the shapes around it, also over S3 or HTTPS.

## Examples

Write a table with a geometry column to a file:

<SqlLogicTest id="data/formats/flatgeobuf/write" hideResult />

Query the file by its name:

<SqlLogicTest id="data/formats/flatgeobuf/by_name" />

Find the shapes in an area. The spatial index of the file answers it:

<SqlLogicTest id="data/formats/flatgeobuf/in_area" />

Load a file into a new table:

<SqlLogicTest id="data/formats/flatgeobuf/create_table" hideResult />

Load one into an existing table:

<SqlLogicTest id="data/formats/flatgeobuf/copy" hideResult />

## Reading FlatGeobuf

`read_flatgeobuf` reads a file, a list of files or the files that match a [glob](../many-files.md#glob-syntax) as one table: a column for each attribute, and the column `geom` with the shape. An attribute name that occurs twice gets a suffix, such as `name_1`. A file name that ends in `.fgb` is read without naming the function. `read_flatgeobuf` takes these parameters:

| Name                | Description                                                                                                          | Type   | Default         |
| :------------------ | :------------------------------------------------------------------------------------------------------------------- | :----- | :-------------- |
| `filename`          | Whether to add a `filename` column with the file each row comes from.                                                | `BOOL` | `false`         |
| `hive_partitioning` | Whether to interpret the path as a [Hive partitioned path](../partitioned-files.md).                                 | `BOOL` | (auto-detected) |
| `union_by_name`     | Whether to [unify the columns](../many-files.md) of files with different attributes by name, rather than by position. | `BOOL` | `false`         |

Files of version 3 of the format are supported, which is what all current software writes. `COPY ... FROM` loads the same columns into a table, with `FORMAT flatgeobuf` or a file name that ends in `.fgb`.

### Filters

In a file with a spatial index, a filter that compares `geom` with a constant shape reads only the features whose bounding box may pass it. That holds for the [operators on bounding boxes](../../reference/sql/functions/geometry.md) such as `&&` and for functions such as `ST_Intersects`, `ST_Contains`, `ST_Within` and `ST_DWithin`. Other filters are applied to their columns first, and the rest of a feature is decoded only when it passes.

### Types

| Type in the file | SQL type |
| :--------------- | :------- |
| Byte, Short, Int, Long | `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` |
| UByte, UShort, UInt, ULong | `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT` |
| Bool | `BOOLEAN` |
| Float, Double | `FLOAT`, `DOUBLE` |
| String, Json | `VARCHAR`, `JSON` |
| DateTime | `TIMESTAMP`, in UTC when the value has a time zone |
| Binary | `BLOB` |

A feature without a shape has a `NULL` in `geom`, and an attribute that a feature leaves out is `NULL`. The type of `geom` carries the coordinate system of the file, which its header gives by number or as a definition. Shapes with Z or M coordinates keep them. Curves, triangulated surfaces and polyhedral surfaces are not supported: the query fails.

### Row Numbers

The virtual column `file_row_number` is the position of the feature in its file, starting at 0. A query returns it only when it names it. An [inverted index over a view](../../search/views.md) of `read_flatgeobuf` keys its rows by it, and through it reads the columns it does not store back from the files.

## Writing FlatGeobuf

`COPY ... TO` writes a table or a query with exactly one geometry column, with `FORMAT flatgeobuf` or a file name that ends in `.fgb`. It takes these options:

| Name    | Description                                                                                                                                                    | Type      | Default |
| :------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------- | :-------- | :------ |
| `index` | Whether to write a spatial index. The features of a file with an index are ordered by their place, and those of a file without one like the rows of the query. | `BOOL`    | `true`  |
| `name`  | The name of the dataset, which other software shows.                                                                                                             | `VARCHAR` | empty   |

Types that the format doesn't have are converted: `NUMERIC` to Double, `DATE` and timestamps to DateTime, and any other type to its text. The infinite dates and timestamps are left out. All shapes of a file have the same axes: [`ST_Force2D`, `ST_Force3D`](../../reference/sql/functions/geometry.md) and their siblings make them so. The points of a `MULTIPOINT` that are empty are left out.

The file gets the SRID of the shapes, or the definition of their coordinate system when it is written in WKT 2. Any other definition is left out, with a warning. A FlatGeobuf file is never compressed, whatever its name.

The function [`ST_AsFlatGeobuf`](../../reference/sql/functions/geometry.md) returns the bytes of a file instead of writing one:

<SqlLogicTest id="data/formats/flatgeobuf/function" />

## Metadata

`flatgeobuf_metadata` returns a row for each file, from its header alone: the name of the dataset, the type and number of its shapes, their bounding box, the EPSG code of the coordinate system and whether the file has a spatial index. The type is `GEOMETRY` when the shapes have different types.

<SqlLogicTest id="data/formats/flatgeobuf/metadata" />
