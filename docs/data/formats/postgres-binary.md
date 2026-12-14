---
redirect_from:
    - /docs/data_import_and_export/postgres_binary
title: PostgreSQL Binary Files
description: "Read files in PostgreSQL's binary COPY format with read_binary by listing column names and types, or load them into a table with COPY FROM and FORMAT binary."
split: headings
sidebar_position: 9
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `read_binary` function reads files in PostgreSQL's binary `COPY` format, such as files written by `COPY ... TO ... (FORMAT binary)`. A binary file does not store the types of its columns, so they are given with `columns`, a struct of column names and type names, in the order of the file's columns. The types must be the ones the file was written with: a value of another width fails with `incorrect binary data format`.

<SqlLogicTest id="data/formats/postgres-binary/example_001" />

## Parameters

| Name | Description | Type | Default |
| :-- | :-- | :-- | :-- |
| `columns` | Column names and types, as a struct (e.g., `{'id': 'INTEGER', 'name': 'TEXT'}`). Required. | `STRUCT` | |
| `file_compression` | With `auto`, decompress `.gz` and `.zst` files when the header matches the suffix. Use `gzip` or `zstd` to force a codec, or `none` to read the file as is. | `VARCHAR` | `auto` |

## Reading

`read_binary` takes a path, a glob or a list of paths, and supports the `filename` and `file_row_number` virtual columns, like the other file readers (`file_row_number` is the byte offset where the row starts in its file), so an [inverted index over a view](../../search/views.md) of it can fetch rows back: see [Multiple Files](../many-files.md). Filters in the `WHERE` clause are evaluated while the file is read, and the columns the query does not use are not decoded, so a filtered query decodes only the columns it needs for the rows it keeps. A value that cannot be decoded fails the query, and the context of the error names the file, the row (its line, or its byte offset when the row is read back by its `file_row_number`) and the column.

`COPY ... FROM ... (FORMAT binary)` reads files the same way, with the columns of its target table.

The PostgreSQL extension accepts the same `file_compression` modes in `read_postgres_binary` and in `COPY ... FROM ... (FORMAT postgres_binary)`. For `read_postgres_binary`, choose a `buffer_size` in bytes large enough for the 19-byte header and for the largest uncompressed row. They do not have to fit together. The default is 32 MiB.
