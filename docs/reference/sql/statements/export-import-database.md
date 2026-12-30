---
redirect_from:
    - /docs/sql/statements/export_and_import_database
title: EXPORT / IMPORT DATABASE
description: "Export a whole database to a directory of SQL and CSV or Parquet files with EXPORT DATABASE, and load it back with IMPORT DATABASE."
split: headings
sidebar_position: 30
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './export-import-database.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `EXPORT DATABASE` command allows you to export the contents of the database to a specific directory. The `IMPORT DATABASE` command allows you to then read the contents again.

## Examples

Export the database to the target directory 'target_directory' as CSV files:

<SqlLogicTest id="reference/sql/statements/export-import-database/example_001" />

Export to directory 'target_directory', using the given options for the CSV serialization:

<SqlLogicTest id="reference/sql/statements/export-import-database/example_002" />

Export to directory 'target_directory', tables serialized as Parquet:

<SqlLogicTest id="reference/sql/statements/export-import-database/example_003" />

Export to directory 'target_directory', tables serialized as Parquet, compressed with Zstd, with a row_group_size of 100,000:

<SqlLogicTest id="reference/sql/statements/export-import-database/example_004" />

Reload the database again:

<SqlLogicTest id="reference/sql/statements/export-import-database/example_005" />

For details regarding the writing of Parquet files, see [Write Parquet files](../../../data/formats/parquet.md#writing-to-parquet-files) and the [`COPY` Statement page](./copy.md).

## `EXPORT DATABASE`

The `EXPORT DATABASE` command exports the full contents of the database – including schema information, tables, views and sequences – to a specific directory that can then be loaded again. It needs a superuser: another role gets `permission denied: superuser required`. A [foreign server](./create-server.md) or an [attached database](./attach.md) of another system can't be exported: copy it into a database with [`COPY FROM DATABASE`](./copy.md#copy-from-database--to) first. The created directory will be structured as follows:

```text
target_directory/schema.sql
target_directory/load.sql
target_directory/public_customers.csv
...
target_directory/public_orders.csv
```

The rows of a table are in a file named `<schema>_<table>`, with the format as its extension. The name is in lower case and has `_` in place of every character other than `a` to `z`. When two tables would get the same name, a number is added to it.

The `schema.sql` file contains the schema statements that are found in the database. It contains the `CREATE SCHEMA`, `CREATE TYPE`, `CREATE DOMAIN`, `CREATE SEQUENCE`, `CREATE TABLE`, `CREATE MACRO`, `CREATE FUNCTION`, `CREATE PROCEDURE`, `CREATE VIEW`, [`CREATE TEXT SEARCH DICTIONARY`](./create-text-search-dictionary/index.md), [`CREATE INDEX`](./create-index.md) and [`CREATE SUBSCRIPTION`](./create-subscription.md) commands, including inverted indexes. What has to wait for the rows is in `load.sql`: foreign keys, constraints that are `NOT VALID`, indexes over views and the views and functions that read such an index, triggers, [jobs](./create-job.md), the positions of the sequences and the `COMMENT ON` commands.

Each sequence is written with its own `START` and, once it has been used or moved with `setval` or `RESTART WITH`, followed by a `SELECT setval(...)` in `load.sql`, so it resumes where it was. A sequence owned by a table column, through a `SERIAL` column or [`OWNED BY`](./create-sequence.md), is attached to that column again with `ALTER SEQUENCE ... OWNED BY`, so dropping the imported table or column still drops the sequence, and truncating the table with `RESTART IDENTITY` still restarts it. Every object is written with its schema, and both files run with the `search_path` of the session that exported, so each name means the same object on import, also in the text of a [macro](./create-macro.md#text-of-a-macro) or of a function whose body is a string. The system catalogs (`pg_catalog` and `information_schema`) are not exported. Privileges are not exported either: roles belong to the server rather than to a database, so the imported objects are owned by the importing role, and `GRANT`s have to be issued again after the import. Jobs keep their schedule and stay suspended when they were; like every imported object they belong to the importing role, so they [run as that role](./create-job.md#security). Subscriptions come back disabled, without the password of their connection.

Roles, tablespaces, secrets, foreign servers and other databases aren't part of a database. When the exported objects use some of them, `schema.sql` starts with their definitions as comments, without passwords and keys. Create them under the same names before the import, otherwise it fails and leaves the database unchanged.

The import uses the schemas that the database has already, such as its default schema `public`, and creates the others. Any other object that exists already makes the import fail. Each text search dictionary is written with its analyzer expression and its feature flags. The expression is stored as the dictionary was compiled: named arguments in place of positional ones, SQL stages as lambdas, and a dictionary used as a stage written out in full. A dictionary copied from another one therefore loads even when the source was dropped. Inverted indexes keep their column list, their per-column options such as `emb hnsw (m = 16, metric = 'cosine')` and their `WITH` options. A view-backed index is written with the interval of its [refresh job](../../../search/views.md#automatic-refresh) as `reindex_interval`, or with `reindex_interval = 0` when it has none, so the importing session's setting does not apply. `ALTER JOB` statements after the index restore the job's schedule and, when they differ from what `reindex_interval` creates, its name and suspension. The import creates each refresh job under its index's name before renaming it, so it fails when another job already has that name at that point, for example after two refresh jobs swapped names; rename such a job before exporting. The index content itself is not exported. `schema.sql` creates the indexes of a table before `load.sql` copies the rows in, so the rows are indexed as they load. An index over a view is created after the rows, from the rows of the view.

The `load.sql` file contains a set of `COPY` statements that can be used to read the data from the CSV files again. The file contains a single `COPY` statement for every table found in the schema, except for a table of generated columns only. Generated columns are not exported; their values are computed again on import. An empty string is written as a quoted empty field and `NULL` as an empty field, so both load back as they were. Options that only say how files are written, such as `COMPRESSION_LEVEL` and `ROW_GROUP_SIZE`, are left out of `load.sql`. `EXPORT DATABASE` refuses the [`csv` options](./copy.md#csv-options) whose files could not be read back: an empty `DELIMITER`, `QUOTE` or `ESCAPE`, a line break in `DELIMITER`, a `NEW_LINE` that is no line break, and `PREFIX` with `SUFFIX`.

### Data formats

Use `FORMAT parquet`: it exports and imports far faster than the text formats and writes far smaller files. The schema round-trips in every format; the data files differ in which values they carry exactly. An export written in one format and imported with `IMPORT DATABASE` gives back:

| `FORMAT` | Data after import |
| :-- | :-- |
| `parquet` | The same values. A type that Parquet holds only in part or not at all, such as `INTERVAL` or `TIMETZ`, is in the file as its text. A `VARIANT` inside of another type, such as `VARIANT[]`, can't be exported. |
| `arrow` | The same values, for every type. A type that Arrow holds only in part or not at all, such as `BIT` or `TIMETZ`, is in the file as its text. |
| `csv` (the default), `text` | The same values. A column with a `UNION` or a `VARIANT` can't be exported. |
| `binary` | The same values. A column with a `UNION`, a `VARIANT` or a type that has nanoseconds (`TIMESTAMP(9)`, `TIMESTAMPTZ_NS`, `TIME_NS`) can't be exported. |
| `json` | The same values, except: a `NUMERIC` passes through a double, so digits beyond its precision change (`1234567890.0123456789` loads as `1234567890.0123457536`); a `BYTEA` loads as the bytes of its escaped text (`\x00\xFF`) rather than the bytes themselves; a `JSON` value loads without its insignificant whitespace, and a JSON `null` loads as SQL `NULL`. A column with a `VARIANT` can't be exported. |

When a column can't be exported, the statement fails with `cannot export column "<column>" of table "<table>" with FORMAT <format>` and writes no file. The values don't depend on the settings of the session that exports, such as `extra_float_digits`.

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

## `IMPORT DATABASE`

The database can be reloaded by using the `IMPORT DATABASE` command again, or manually by running `schema.sql` followed by `load.sql` to re-load the data. `IMPORT DATABASE` loads into the current database, reads the files from the directory that it is given, also when the directory was moved since the export, and leaves the `search_path` of the session as it was. It is one statement: when a part of it fails, the database is unchanged.

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />
