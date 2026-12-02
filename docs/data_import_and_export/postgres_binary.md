---
title: PostgreSQL Binary Files
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `read_pg_binary` function reads files in PostgreSQL's binary `COPY` format, such as files written by `COPY ... TO ... (FORMAT binary)`. A binary file does not store the types of its columns, so they are given with `columns`, a struct of column names and type names, in the order of the file's columns. The types must be the ones the file was written with: a value of another width fails with `incorrect binary data format`.

<SqlLogicTest id="data_import_and_export/postgres_binary/example_001" />

## Parameters

| Name | Description | Type | Default |
| :-- | :-- | :-- | :-- |
| `columns` | Column names and types, as a struct (e.g., `{'id': 'INTEGER', 'name': 'TEXT'}`). Required. | `STRUCT` | |

## Reading

`read_pg_binary` takes a path, a glob or a list of paths, and supports the `filename` virtual column, like the other file readers: see [Multiple Files](multiple_files/overview.md). Filters in the `WHERE` clause are evaluated while the file is read, and the columns the query does not use are not decoded, so a filtered query decodes only the columns it needs for the rows it keeps. A value that cannot be decoded fails the query, and the context of the error names the file, the row and the column.

`COPY ... FROM ... (FORMAT binary)` reads files the same way, with the columns of its target table.
