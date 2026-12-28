---
title: Reading OpenStreetMap Files
sidebar_label: OpenStreetMap
description: Query OpenStreetMap data in .osm.pbf files with read_osm, filter elements by their tags, and build lines from the nodes of a way.
sidebar_position: 14
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

## Examples

Count the elements of a file by naming it:

<SqlLogicTest id="data/formats/osm/by_name" />

List the places with an `amenity` tag:

<SqlLogicTest id="data/formats/osm/nodes" />

Build the line of each road from the nodes it passes:

<SqlLogicTest id="data/formats/osm/ways" />

## Reading OpenStreetMap Files

[OpenStreetMap](https://www.openstreetmap.org/) publishes its map as [PBF files](https://wiki.openstreetmap.org/wiki/PBF_Format), whole or by region, whose names end in `.osm.pbf`. `read_osm` reads a file, a list of files or the files that match a [glob](../many-files.md#glob-syntax) as one table with a row for each element. A large file is read on several threads, and only the columns a query uses are decoded. `read_osm` takes these parameters:

| Name                | Description                                                                          | Type   | Default         |
| :------------------ | :----------------------------------------------------------------------------------- | :----- | :-------------- |
| `filename`          | Whether to add a `filename` column with the file each row comes from.                | `BOOL` | `false`         |
| `hive_partitioning` | Whether to interpret the path as a [Hive partitioned path](../partitioned-files.md). | `BOOL` | (auto-detected) |

The blocks of a file may be uncompressed or compressed with zlib, LZ4 or Zstandard. A file compressed with LZMA or bzip2 fails the query.

## Columns

| Column | Type | What is in it |
| :----- | :--- | :------------ |
| `kind` | `ENUM` | `node`, `way` or `relation` |
| `id` | `BIGINT` | The number of the element, unique among those of its kind |
| `tags` | `MAP(VARCHAR, VARCHAR)` | The tags, or `NULL` when it has none |
| `refs` | `BIGINT[]` | The nodes of a way or the members of a relation, in their order |
| `lat`, `lon` | `DOUBLE` | The place of a node, in degrees |
| `ref_roles` | `VARCHAR[]` | The role of each member of a relation, `NULL` for one without |
| `ref_types` | `ENUM[]` | The kind of each member of a relation |
| `version` | `INTEGER` | How often the element was changed |
| `changeset` | `BIGINT` | The set of changes the last one belongs to |
| `timestamp` | `TIMESTAMPTZ` | When it was last changed |
| `uid`, `user` | `INTEGER`, `VARCHAR` | Who changed it |

A column that doesn't apply to an element is `NULL`, and so are the last five for a file without that information. Many published files leave out `uid` and `user`.

An OpenStreetMap file has no lines or polygons, only the nodes they pass. Join the elements with themselves on `refs`, as in the example above, to build them.

### Row Numbers

The virtual column `file_row_number` identifies each element in its file. It is a `BIGINT` that increases along the file, but it is not the position of the element: use it to order or tell apart the elements of a file, not to count them. A query returns it only when it names it. An [inverted index over a view](../../search/views.md) of `read_osm` keys its rows by it, and through it reads the columns it does not store back from the files.
