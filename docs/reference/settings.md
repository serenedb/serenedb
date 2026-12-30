---
redirect_from:
- /docs/configuration/overview
- /docs/configuration/pragmas
title: "Settings: SET, SHOW and every SereneDB setting"
description: "Change SereneDB settings with SET and RESET, read them with SHOW, current_setting() or pg_settings, and look up each setting's type, scope and default."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Settings control how the SereneDB server works, such as how much memory queries use, how long a statement may run and how values print. `SET` changes a setting, and `SHOW` reads it:

<SqlLogicTest id="reference/settings/set_and_show" />

[All settings](#configuration-reference) lists every setting with its type, scope and default value.

<a id="examples"></a>

## Change a setting

`SET name = value` changes a setting, and `SET name TO value` does the same. `RESET name` returns it to its default:

<SqlLogicTest id="reference/settings/reset" />

The scope of a change decides where it applies:

- `SESSION`: the current session, until it ends or resets the setting.
- `LOCAL`: the current transaction, until it ends.
- `GLOBAL`: the whole server, in every session that has not set a value of its own, until the server stops. Only a superuser can make such a change.

After a restart, `GLOBAL` settings have their defaults again. `hba` and `sdb_ident` are exceptions: the server keeps them in files. A few [flags of `serened`](./cli/serened.mdx), such as `--cpu_threads` and `--temp_directory`, set a value at startup. [Configure the server](../operate/configure.md) shows how flags, settings and the defaults of roles and databases work together.

A plain `SET` changes a setting at its own scope, which the Scope column of [All settings](#configuration-reference) gives. `SET SESSION`, `SET LOCAL` and `SET GLOBAL` name the scope, for the settings that take it:

<SqlLogicTest id="reference/settings/set_local" />

<SqlLogicTest id="reference/settings/set_global" />

A plain `RESET` also works at the setting's own scope. A setting whose scope is `GLOBAL` and whose context is `user` also takes a value for one session. `SET SESSION` sets that value, and `RESET SESSION` removes it again:

<SqlLogicTest id="reference/settings/set_session" />

Some settings do not take every scope:

- Most `GLOBAL` settings whose context is `superuser`, such as `temp_directory` and `s3_url_scheme_aliases`, take a value only for the whole server.
- Most `SESSION` settings whose context is `superuser`, such as `s3_region` and `http_timeout`, take no value for one transaction.
- A few `SESSION` settings, such as `search_path` and `profiling_output`, take no value for the whole server.

A change at a scope the setting does not take fails:

<SqlLogicTest id="reference/settings/set_scope_error" />

`RESET ALL` removes every value the session has set. Any role may run it, and it also removes the values of settings that only a superuser may change. It keeps the role that `SET ROLE` chose:

<SqlLogicTest id="reference/settings/reset_all" />

A query can change a setting with `set_config(name, value, is_local)`, which acts as `SET LOCAL` when `is_local` is true and as `SET` otherwise. [`SET`](./sql/statements/set.md) describes the statements in full.

## Read a setting

`SHOW name` returns the value of one setting. `SHOW ALL` returns every setting with its value and description:

<SqlLogicTest id="reference/settings/show_all" hideResult />

`current_setting(name)` returns the value inside a query:

<SqlLogicTest id="reference/settings/current_setting" />

A setting whose default is `NULL` reads as an empty text until it is set.

The `pg_settings` view lists the settings with their values. Its `context` column tells [who may change a setting](#who-may-change-and-read-settings):

<SqlLogicTest id="reference/settings/pg_settings" />

[`sdb_settings()`](./system-catalogs/sdb-functions.md#sdb_settings) lists them with their types:

<SqlLogicTest id="reference/settings/sdb_settings" />

## Who may change and read settings

The Context column of [All settings](#configuration-reference), like the `context` column of `pg_settings`, tells who may change a setting for a session:

- `user`: any role.
- `superuser`: only a superuser.
- `internal`: nobody. The setting is read-only.

A change for the whole server always needs a superuser. This covers `SET GLOBAL`, `RESET GLOBAL`, and a plain `SET` or `RESET` of a setting whose scope is `GLOBAL`. Other roles get `permission denied to set parameter`, and they can change a `GLOBAL` setting whose context is `user` with `SET SESSION`. Here a role without the superuser attribute changes a setting for its session, and fails to change `max_wal_size`:

<SqlLogicTest id="reference/settings/permission_denied" />

Some settings can be read only by a superuser or a member of `pg_read_all_settings`:

- The settings that name a directory or file on the server, such as `temp_directory`.
- Most settings of object stores and HTTP requests, such as `s3_region` and `http_timeout`.
- The time limits of the database connectors, such as `pg_statement_timeout_millis`.
- `parquet_metadata_cache` and most settings of Iceberg tables.

`SHOW ALL`, `pg_settings` and `sdb_settings()` leave out the settings a role cannot read, and `SHOW` of such a setting fails:

<SqlLogicTest id="reference/settings/read_denied" />

The settings that hold credentials or authentication rules can be read only by a superuser:

- `azure_credential_chain`
- `azure_proxy_password`
- `azure_proxy_user_name`
- `azure_storage_connection_string`
- `extra_http_headers`
- `hba`
- `http_proxy_password`
- `http_proxy_username`
- `s3_access_key_id`
- `s3_secret_access_key`
- `s3_session_token`
- `sdb_ident`

A member of `pg_read_all_settings` reads `temp_directory`, and fails to read `hba`:

<SqlLogicTest id="reference/settings/read_all_settings" />

<a id="resource-management"></a>

## Memory limit

The server's `memory_limit` caps the memory that queries reserve across the server, including memory for parsing SQL and for the rows they work on. Only a superuser can change it, with `SET GLOBAL memory_limit`. Set a size such as `10GB` or a share of the memory available to the server such as `50%`. Planning and the results of queries can use memory beyond the limit.

Available memory is the machine's memory or the memory limit of the server's container or `systemd` unit, whichever is lower. On Linux, `SLURM_MEM_PER_NODE` overrides both. If only `SLURM_MEM_PER_CPU` is set, the server uses that value times the number of logical cores.

The default is 80% of the available memory, or less where that would leave too little for everything else. A machine keeps at least 1200 MiB for the server's own needs, the files it reads, the operating system and other programs. A container, a `systemd` unit with a memory limit or a SLURM allocation keeps at least 400 MiB for the server's own needs and the files it reads. The default never falls below half of the available memory:

| Memory | Default on a machine | Default in a container |
|---|---|---|
| 1 GiB | 512 MiB | 624 MiB |
| 2 GiB | 1 GiB | 1.6 GiB |
| 4 GiB | 2.8 GiB | 3.2 GiB |
| 6 GiB or more | 80% | 80% |

`SET GLOBAL memory_limit = '80%'` sets 80% on a machine of any size.

<SqlLogicTest id="reference/settings/memory_limit" />

Any role can set a session limit with `SET` or a transaction limit with `SET LOCAL`. The session limit covers all its queries together. Their memory also counts toward the server limit. `SHOW memory_limit` shows the session's configured limit even when the server limit is lower. If the session has no limit of its own, it shows the server limit. `RESET memory_limit` restores the session's starting value.

<SqlLogicTest id="reference/settings/memory_limit_session" />

- When a session reaches its limit, only its own queries spill to the [temporary directory](#temp-directory-for-spilling-data-to-disk) or fail. Other sessions keep their memory.
- A limit lower than what the session already uses takes nothing away from it: the next request for memory spills or fails.
- Memory that sessions share, such as cached data of tables, indexes and files, counts only against the limit of the server.
- The smallest limit a session can have is 64 KiB. `-1` or `none` sets no limit for the session, and the limit of the server still applies.
- [Defaults for roles and databases](../operate/configure.md#defaults-for-roles-and-databases) shows how to give every new session of a role or a database its limit.

Small allocations can put the server about 2 MiB over the limit, and concurrent requests can briefly exceed that allowance. The same holds for the limit of a session. If the server cannot free enough memory for a request, the query fails. The error tells how much memory was in use, and says `by this session` when the limit of the session was reached:

<SqlLogicTest id="reference/settings/memory_limit_exceeded" />

If the operating system stops the server for using too much memory, set the limit lower, such as to `50%` or `60%`. [Out-of-memory issues](../analytics/performance/memory.md) lists more ways to avoid such errors.

`operator_memory_limit` caps the memory of the sorts and hash tables of each query in a session.

## Threads

`threads` caps the threads the queries of a session run on: the number of CPU cores by default. Here and in the other defaults that depend on it, that is the number of cores the server may use: a CPU quota or CPU set of its container or `systemd` unit, its CPU affinity and the `SLURM_CPUS_ON_NODE` environment variable lower it, and a quota of 1.5 cores counts as 2. `SET GLOBAL threads` changes the size of the server's thread pool:

<SqlLogicTest id="reference/settings/threads_global" />

[Threads](./sql/statements/set.md#threads) on the `SET` page explains how the values for the server, the session and the transaction combine.

## Temp directory for spilling data to disk

Data of queries and rows of temporary tables that do not fit in memory go to `temp_directory`. By default it is the `temp` folder of the server directory, or the directory the `--temp_directory` flag of `serened` names. `max_temp_directory_size` caps the space it takes: 90% of the available disk space by default. The `--max_temp_directory_size` flag of `serened` sets it at startup, such as when several servers share a disk:

<SqlLogicTest id="reference/settings/temp_directory" />

## Profiling

A profile shows how long each part of a query takes. Without `profiling_output`, the server prints profiles to the standard error of the `serened` process, and the client receives nothing. [`EXPLAIN ANALYZE`](../analytics/performance/query-plans.md) returns the profile of one query to the client.

### Enable profiling

`enable_profiling` turns profiling on and names the format of the profiles. `query_tree` prints the physical plan with the metrics of each operator:

<SqlLogicTest id="reference/settings/enable_profiling" />

### Profiling coverage

By default, `profiling_coverage` is `SELECT`, and only `SELECT` statements are profiled. `ALL` profiles every statement, such as `INSERT` and `ATTACH`:

<SqlLogicTest id="reference/settings/profiling_coverage" />

### Profiling format

`query_tree_optimizer` adds the metrics of the planner and the optimizer to the plan that `query_tree` prints, and `json` writes the profile as JSON. [All settings](#logging-metrics-and-profiling) lists every format:

<SqlLogicTest id="reference/settings/profiling_format" />

`no_output` profiles queries and prints nothing. With the [logger](#logging) at the `DEBUG` level, the log gets the metrics of each profiled query as messages of the type `Metrics`, whatever the format:

<SqlLogicTest id="reference/settings/profiling_no_output" />

### Profiling output

`profiling_output` names a file on the server for the profiles. Each query overwrites it, so the file holds the profile of the last query:

<SqlLogicTest id="reference/settings/profiling_output" />

The name of the file ends in `.txt` or in the extension of the format, such as `.json` for `json`. Another name fails:

<SqlLogicTest id="reference/settings/profiling_output_extension" />

### Disable profiling

`PRAGMA disable_profiling` turns profiling off, and `PRAGMA enable_profiling` turns it on again in the format that `enable_profiling` named last:

<SqlLogicTest id="reference/settings/pragma_profiling" />

`RESET enable_profiling` turns profiling off and forgets the format, so a later `PRAGMA enable_profiling` uses `query_tree`:

<SqlLogicTest id="reference/settings/disable_profiling" />

<a id="query-optimization"></a>
<a id="optimizer"></a>

## Selectively disabling optimizers

`disabled_optimizers` skips the optimizer rules it names. It helps to debug a plan, and production queries should leave it empty. [`sdb_optimizers()`](./system-catalogs/sdb-functions.md#sdb_optimizers) lists the rules, and `RESET` turns them all back on:

<SqlLogicTest id="reference/settings/disabled_optimizers" />

Setting `enable_optimizer` to `false` turns the whole optimizer off. Its scope is `GLOBAL`, so `SET SESSION` keeps the change to the current session:

<SqlLogicTest id="reference/settings/disable_optimizer" />

`PRAGMA disable_optimizer` and `PRAGMA enable_optimizer` do the same for the session:

<SqlLogicTest id="reference/settings/pragma_optimizer" />

## IEEE floating-point operation semantics

A division by zero fails with a `Division by zero` error:

<SqlLogicTest id="reference/settings/division_by_zero" hideResult />

With `ieee_floating_point_ops` on, floating-point math follows IEEE 754. A division by zero returns `Infinity`, `NaN` or `-Infinity`:

<SqlLogicTest id="reference/settings/ieee_floating_point_ops" />

<a id="collations"></a>
<a id="default-ordering-for-nulls"></a>
<a id="ordering-by-non-integer-literals"></a>

## Sort order and collation

`default_null_order`, `default_order` and `default_collation` apply to the queries that do not name a `NULL` order, a direction or a collation. Their scope is `GLOBAL`, so `SET SESSION` keeps a change to the current session:

<SqlLogicTest id="reference/settings/null_order" />

Where `NULL` values sort can also depend on the direction. With `nulls_last_on_asc_first_on_desc`, they come last in ascending order and first in descending order, and `nulls_first_on_asc_last_on_desc` does the opposite:

<SqlLogicTest id="reference/settings/null_order_direction" />

`default_collation` applies a collation, such as `nocase`, to the comparisons that name none:

<SqlLogicTest id="reference/settings/default_collation" />

`ORDER BY` with a string literal fails, since the literal does not change the order:

<SqlLogicTest id="reference/settings/order_by_literal" />

`order_by_non_integer_literal` allows such a query:

<SqlLogicTest id="reference/settings/order_by_literal_allowed" />

## EXPLAIN output

`explain_output` sets the plans [`EXPLAIN`](../analytics/performance/query-plans.md) shows. `physical_only`, the default, shows the physical plan, `optimized_only` the optimized logical plan, and `all` every plan:

<SqlLogicTest id="reference/settings/explain_output" />

## Progress bar

`enable_progress_bar_print` prints a progress bar for each query that runs longer than `progress_bar_time` milliseconds. It needs `enable_progress_bar`, which is on by default. The bar goes to the standard output of the `serened` process, and the client does not receive it:

<SqlLogicTest id="reference/settings/progress_bar" />

`PRAGMA enable_print_progress_bar` and `PRAGMA disable_print_progress_bar` turn the printing on and off. `PRAGMA enable_progress_bar` and `PRAGMA disable_progress_bar` do the same for `enable_progress_bar`:

<SqlLogicTest id="reference/settings/progress_bar_pragmas" />

<a id="query-log"></a>

## Logging

`enable_logging` turns the [logger](../operate/logging.md) on, `logging_level` sets the lowest level it records, and `logging_storage` sets where it keeps the messages. `CALL enable_logging(...)` sets them in one call. With the storage `memory`, `sdb_logs` returns the messages.

`write_log(message, level := ..., scope := ...)` adds a message to the log and returns `NULL`. A `NULL` message adds nothing. Its `log_type` parameter gives the message a type:

<SqlLogicTest id="reference/settings/write_log" />

When the logger records warnings (`enable_logging` is on and `logging_level` is `WARNING` or lower), `warnings_as_errors` makes a statement that gives a warning fail with the text of the warning, whether the warning would go to its client, such as `there is no transaction in progress`, or comes from `write_log`. The server's own warnings, one written with `scope := 'database'`, and those of a login are only recorded.

At the `DEBUG` level, the logger keeps the text of each query as a message of the type `QueryLog`:

<SqlLogicTest id="reference/settings/logging_query_log" />

`sdb_settings()` shows the settings of the logger:

<SqlLogicTest id="reference/settings/logging_settings" />

<a id="returning-errors-as-json"></a>

## Error messages

`errors_as_json` makes [`serenedb shell`](./cli/serenedb-shell.md) print each error as one JSON object, which a script can parse. It has the [SQLSTATE](./error-codes.md) of the error and, where there is one, the position in the query, counted from 0, a detail and a hint:

```bash
serenedb shell -c "SET errors_as_json = true; CREATE TABLE items (id INTEGER); SELECT * FROM item;"
```

```json
{"exception_type":"Invalid Input","exception_message":"relation \"item\" does not exist","sqlstate":"42P01","position":"74","hint":"Did you mean \"items\"?"}
```

Clients over the PostgreSQL protocol get the usual error messages either way.

An error about a table or another object that does not exist suggests a similar name that does:

<SqlLogicTest id="reference/settings/catalog_error" />

The server looks for the suggestion in at most `catalog_error_max_schemas` schemas. With thousands of attached databases, a lower value makes such errors faster:

<SqlLogicTest id="reference/settings/catalog_error_max_schemas" />

<a id="checkpointing"></a>
<a id="compression"></a>
<a id="force-compression"></a>
<a id="disabled-compression-methods"></a>
<a id="block-sizes"></a>

## Compression and block size

`force_compression` makes data written afterwards use one compression method where it can, and `disabled_compression_methods` rules methods out:

<SqlLogicTest id="reference/settings/compression" />

Data is compressed when it is written to disk, and `pragma_storage_info` shows rows that are still in memory as `Uncompressed`. A table writes its rows once its committed changes reach `segment_memory_max`, or at once with `VACUUM (FLUSH_TABLE)`. A large insert can write part of its rows right away.

`default_block_size` sets the block size of tables created afterwards in a database without `BLOCK_SIZE`. It is a power of two from 16384 to 262144, the default. A database can take its own with [`CREATE DATABASE`](./sql/statements/create-database.md), and so can a table with [`CREATE TABLE`](./sql/statements/create-table.md#table-options):

<SqlLogicTest id="reference/settings/block_size" />

A table compresses its text columns in segments of about twice its block size.

<a id="metadata"></a>
<a id="query-verification-for-development"></a>

## PRAGMA statements

`PRAGMA` statements return information about the server and its databases, take an action, or change a setting in a short form. A short form is a `SET` too: it needs the same privilege, `lock_configuration` refuses it, and `ROLLBACK` undoes it. `PRAGMA name = value` is not supported: use `SET name = value`.

| PRAGMA | Table function or view | What it does |
| --- | --- | --- |
| `PRAGMA show_databases` |  | Lists the databases, the same as [`SHOW DATABASES`](./sql/statements/show.md#show-databases). |
| `PRAGMA show_tables` |  | Lists the tables and views of the current schema. |
| `PRAGMA show_tables_expanded` |  | Lists the tables and views of every schema with their columns and types. |
| `PRAGMA storage_info('name')` | `pragma_storage_info('name')` | Lists the segments a table stores its columns in, with their compression. |
| `PRAGMA database_size` | `pragma_database_size()` | Returns the size of each database. |
| `PRAGMA functions` |  | Lists every function with its parameters and return type. |
| `PRAGMA version` | `pragma_version()` | Returns the SereneDB release and the commit it was built from. |
| `PRAGMA platform` | `pragma_platform()` | Returns the platform the server was built for: `linux_amd64` or `linux_arm64`. |
| `PRAGMA user_agent` | `pragma_user_agent()` | Returns the user agent of the server's HTTP requests, in the form `serenedb/<release>(<platform>) server`. |
| `PRAGMA add_parquet_key('name', 'key')` |  | Adds a named key for [Parquet encryption](../data/formats/parquet-metadata-and-encryption.md). |
| `PRAGMA tpch(n)` |  | Runs TPC-H query `n` on the tables `dbgen` created. |
| `PRAGMA tpcds(n)` |  | Runs TPC-DS query `n` on the tables `dsdgen` created. |
| `PRAGMA enable_profiling` |  | Turns profiling on, in the format `enable_profiling` named last: `query_tree` by default. |
| `PRAGMA enable_profile` |  | The same as `PRAGMA enable_profiling`. |
| `PRAGMA disable_profiling` |  | Turns profiling off. |
| `PRAGMA disable_profile` |  | The same as `PRAGMA disable_profiling`. |
| `PRAGMA enable_progress_bar` |  | Turns `enable_progress_bar` on. |
| `PRAGMA disable_progress_bar` |  | Turns `enable_progress_bar` off. |
| `PRAGMA enable_print_progress_bar` |  | Turns `enable_progress_bar_print` on. |
| `PRAGMA disable_print_progress_bar` |  | Turns `enable_progress_bar_print` off. |
| `PRAGMA enable_optimizer` |  | The same as `SET SESSION enable_optimizer = true`. |
| `PRAGMA disable_optimizer` |  | The same as `SET SESSION enable_optimizer = false`. |
| `PRAGMA verify_parallelism` |  | For testing: splits each query of the session into many small parallel tasks. |
| `PRAGMA disable_verify_parallelism` |  | Turns `PRAGMA verify_parallelism` off. |

In a `FROM` clause, the names of the second column return the same rows as their `PRAGMA`, so a query can filter and join them.

A superuser is needed for these `PRAGMA` statements and their table functions:

- `PRAGMA database_size` and `PRAGMA show_databases`
- `PRAGMA show_tables`, `PRAGMA show_tables_expanded` and `PRAGMA storage_info`
- `PRAGMA functions`

The same holds for `PRAGMA add_parquet_key`. `PRAGMA version` and the statements that turn a feature on or off work for any role.

<a id="schema-information"></a>
<a id="show-databases"></a>

### Databases

`PRAGMA show_databases` lists the names of the databases:

<SqlLogicTest id="reference/settings/pragma_show_databases" />

<a id="table-information"></a>

### Tables and columns

`PRAGMA show_tables` lists the tables and views of the current schema:

<SqlLogicTest id="reference/settings/pragma_show_tables" />

`PRAGMA show_tables_expanded` lists the tables and views of every schema, with the names and types of their columns. [`DESCRIBE`](./sql/statements/describe.md) shows the columns of one table in more detail:

<SqlLogicTest id="reference/settings/pragma_show_tables_expanded" />

### Functions and collations

`PRAGMA functions` lists every function with its parameters and return type:

<SqlLogicTest id="reference/settings/pragma_functions" hideResult />

`pg_collation` lists the collations:

<SqlLogicTest id="reference/settings/pg_collation" />

### Storage information

`pragma_storage_info` returns one row per segment of each column, with its row range in `start` and `count` and its compression method in `compression`:

<SqlLogicTest id="reference/settings/pragma_storage_info" />

| Column | Type | Description |
| --- | --- | --- |
| `row_group_id` | `BIGINT` | The row group of the segment, the same as `segment_id`. |
| `column_name` | `VARCHAR` | The name of the column. |
| `column_id` | `BIGINT` | The position of the column, from 0. |
| `column_path` | `VARCHAR` | The part of the column the segment holds, such as `[0]` for the values of the first column and `[0, 0]` for their `NULL` flags. |
| `segment_id` | `BIGINT` | The number of the segment. |
| `segment_type` | `VARCHAR` | The type of the values in the segment, or `VALIDITY` for `NULL` flags. |
| `start` | `BIGINT` | The first row of the segment. |
| `count` | `BIGINT` | How many rows the segment holds. |
| `compression` | `VARCHAR` | The compression method. Rows that are still in memory show `Uncompressed`. |
| `stats` | `VARIANT` | The statistics of the segment, such as its minimum, its maximum and whether it holds `NULL` values. |
| `has_updates` | `BOOLEAN` | Whether rows of the segment were updated after it was written. |
| `persistent` | `BOOLEAN` | Always true. |
| `block_offset` | `BIGINT` | Where the segment starts in its file. |
| `segment_info` | `VARCHAR` | Details of the compressed segment, only with `include_segment_info := true`. |

### Database size

`PRAGMA database_size` returns one row per database of this server, with its size on disk and the server's memory use:

<SqlLogicTest id="reference/settings/pragma_database_size" hideResult />

| Column | Type | Description |
| --- | --- | --- |
| `database_name` | `VARCHAR` | The name of the database. |
| `database_size` | `VARCHAR` | The size on disk of the database's tables and inverted indexes. |
| `block_size` | `BIGINT` | The block size of tables created in the database without one of their own: its `BLOCK_SIZE`, or else `default_block_size`. |
| `memory_usage` | `VARCHAR` | The memory the server uses of its `memory_limit`, the same in every row. |
| `memory_limit` | `VARCHAR` | The `memory_limit` of the server, the same in every row. |

Databases of other servers, attached or made with [`CREATE SERVER`](./sql/statements/create-server.md), are not listed.

<a id="information-on-serenedb"></a>
<a id="platform"></a>
<a id="user-agent"></a>

### Version

`PRAGMA version` returns the SereneDB release in `library_version` and the commit it was built from in `source_id`:

<SqlLogicTest id="reference/settings/pragma_version" hideResult />

`PRAGMA user_agent` returns the user agent of the server's HTTP requests, in the form `serenedb/<release>(<platform>) server`; in `serenedb shell` it ends with `shell`:

<SqlLogicTest id="reference/settings/pragma_user_agent" hideResult />

[SereneDB Environment](../operate/monitoring.md) shows more ways to check the version, the build and the platform.

## All settings {#configuration-reference}

Each table lists the settings of one part of the server. The Scope column gives the scope a plain `SET` changes, and the Context column [who may change the setting](#who-may-change-and-read-settings). A read-only setting cannot be changed. The Default value column gives the value a session gets from a server started without flags.

The tables leave out most settings for testing the engine, which `sdb_settings(debug := true)` lists. Their names start with `debug_`, and only a superuser may change them. [Debugging and unsafe options](#debugging-and-unsafe-options) lists some of them under a second name.

Every setting on this page is also an object in the [documentation catalog](./sql/functions/docs.md#the-object-catalog), which a query can search:

<SqlLogicTest id="reference/settings/search_docs" hideResult />

### Search and indexing

Background maintenance of tables and of inverted indexes on views, and the settings that tune full-text and vector search.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `compaction_floor_segment_bytes` | Segments smaller than this many bytes count as the same size when background compaction picks segments to merge. A table's or index's `WITH (compaction_floor_segment_bytes = ...)` overrides it. | `UBIGINT` | `SESSION` | `user` | `2097152` |
| `compaction_interval` | How often background compaction runs, in milliseconds, for tables and inverted indexes on views created afterwards. `0` turns background compaction off, and `VACUUM (COMPACT_*)` still merges on request. `WITH (compaction_interval = ...)` overrides it, and `ALTER TABLE` or `ALTER INDEX ... SET` changes it later. | `UINTEGER` | `SESSION` | `user` | `1000` |
| `compaction_max_merges` | Limits how much background compaction of tables and of inverted indexes on views adds to a busy server: while this many merges run at once, in any database, background compaction checks no further table. Every merge counts, but only background compaction waits: merges that `VACUUM` runs, the rewrite of the segment with the most deletes, and writes and merges of a table's in-memory rows start at once. Rows a write or an index build puts on disk as segments of their own are not merges and do not count. `0` sets no limit. | `UINTEGER` | `GLOBAL` | `superuser` | `0` |
| `compaction_max_segments` | The most segments one background compaction merges. `WITH (compaction_max_segments = ...)` overrides it. | `UINTEGER` | `SESSION` | `user` | `10` |
| `compaction_max_segments_bytes` | The most bytes one background compaction merges. `WITH (compaction_max_segments_bytes = ...)` overrides it. | `UBIGINT` | `SESSION` | `user` | `5368709120` |
| `compaction_threads` | The most threads each background merge of a table or of an inverted index on a view runs on: background compaction and the writes of rows held in memory to disk, their vector index builds included, and the snapshots of background checkpoints. `0` uses half of `threads`, at least 1. A higher value finishes a merge sooner, and a lower one leaves more of the machine to queries. `VACUUM` runs on the `threads` of its session. At most 1024. | `UINTEGER` | `GLOBAL` | `superuser` | `0` |
| `reindex_interval` | For inverted indexes on views created afterwards: the time in milliseconds from the end of one reindex pass to the start of the next. A value above `0` creates a [job](../search/views.md#automatic-refresh) named after the index, and `0` creates none. `WITH (reindex_interval = ...)` overrides it, and `ALTER INDEX ... SET` and `RESET` change it later. The job reads an Iceberg table without a version hint only after `SET GLOBAL unsafe_enable_version_guessing = true`, since it does not see the setting of a session. | `UINTEGER` | `SESSION` | `user` | `0` |
| `sdb_ann_force_exact` | When on, a vector search (`ORDER BY <distance> LIMIT k`, or a distance range) compares every row that has a vector and returns the exact answer, with the work split across the scan's threads. Off, the planner may use a vector index. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `sdb_ann_rescore_width` | How many candidates a search on a quantized vector index checks again at full precision. A larger value checks more candidates and misses fewer neighbors. `0` answers from the quantized codes, which is faster and limits recall. `-1` picks a width that suits the index's quantization. Indexes with `quant = 'none'` are never checked again. | `DOUBLE` | `SESSION` | `user` | `-1` |
| `sdb_compact_target_segments` | How many segments `VACUUM (COMPACT_*)` leaves in a table. `0` and `1` merge every segment into one. A larger value N merges the segments into N groups, up to `threads` groups at a time, which finishes sooner and needs more memory. A table with N segments or fewer is left as it is. | `UINTEGER` | `SESSION` | `user` | `1` |
| `sdb_disable_top_k_optimization` | When on, `ORDER BY <scorer>(...) DESC LIMIT k` over an inverted index scores every matching row, which is slower. Use it to compare plans. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `sdb_index_profile_nodes` | When on, `EXPLAIN ANALYZE` and the profiling output also time the steps of an inverted index scan. The scan runs slower, and the times are estimated from a sample of calls. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `sdb_lookup_join_source_hop` | When on, a query over an inverted index that keeps `k` rows and returns columns the index does not store reads them in two `LOOKUP_JOIN` steps: the keys from the index, then the columns from the source. Use it to compare plans. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `sdb_hnsw_column_filter` | How an HNSW search checks a `WHERE` condition the index cannot answer: `read` reads the columns of each row the search reaches, `fold` evaluates the condition on the whole segment first, and `auto` picks the cheaper one. | `VARCHAR` | `SESSION` | `user` | `auto` |
| `sdb_hnsw_ef_search` | How many candidates each segment's HNSW search keeps. A higher value raises recall and latency. `-1` uses the index's `ef_construction` or the query's `LIMIT`, whichever is larger; a value you set is raised only to what the `LIMIT` needs. | `INTEGER` | `SESSION` | `user` | `-1` |
| `sdb_hnsw_filter_mode` | How an HNSW index runs a vector search that has a `WHERE` condition. `scan` scores every row the condition admits, and `auto` picks a mode from the condition's estimated selectivity. The graph modes `walk`, `prune`, `twohop` and `bridge` differ in how the search steps past rows the condition rejects. | `VARCHAR` | `SESSION` | `user` | `auto` |
| `sdb_ivf_max_search_fanout` | The most centroids a search through a multi-level IVF index keeps at each level. A lower value scores fewer centroids and can lower recall. `-1` sets no limit. | `INTEGER` | `SESSION` | `user` | `-1` |
| `sdb_ivf_min_search_fanout` | The fewest centroids a search through a multi-level IVF index keeps at each level. A higher value reaches clusters a narrow search misses. `-1` sets no limit. | `INTEGER` | `SESSION` | `user` | `-1` |
| `sdb_ivf_posting_size` | The target number of vectors in one list of an IVF index, read when the index is created. A smaller value builds an index with more levels, which is mostly useful for testing. | `INTEGER` | `SESSION` | `user` | `1024` |
| `sdb_ivf_sample_factor` | The share of rows used to train the centroids of an IVF index when it is created, above 0 and at most 1. | `DOUBLE` | `SESSION` | `user` | `0.2` |
| `sdb_ivf_search_nprobe` | How many lists of an IVF index each segment scans per vector search. A higher value raises recall and latency. `-1` picks a number per segment from the `LIMIT` and the segment's size, which kept recall between 0.91 and 0.96 in the [measurements](../search/vector-tuning.md#ivf-nprobe). | `INTEGER` | `SESSION` | `user` | `-1` |
| `sdb_levenshtein_max_terms` | The most dictionary terms a fuzzy search with `ts_levenshtein` expands to in each index segment. The terms closest to the query are kept, and the others neither match nor count for scoring. A higher limit finds more matches on a wide expansion, and costs more work per query. `0` sets no limit. | `INTEGER` | `SESSION` | `user` | `50` |
| `sdb_maxsim_overfetch` | How many index entries each query vector keeps in a [MaxSim search](../search/vector-search.md#maxsim), as a multiple of the `LIMIT`. A higher value raises recall and latency. Must be positive. | `UINTEGER` | `SESSION` | `user` | `10` |
| `sdb_object_cache_size` | Total bytes all databases share for decompressed column data and other reusable objects. Once it is full, column data read afterwards is not kept. Objects leave, least recently used first, when memory runs short, when the limit is lowered, or when a compaction or another object needs the room. Objects still in use count toward the server's `memory_limit` until the last reader releases them. A smaller cache saves memory and makes repeated reads slower. `0` uses an eighth of the server's `memory_limit`, at least 256 MB. | `UBIGINT` | `GLOBAL` | `superuser` | `0` |
| `sdb_pattern_cache_size` | Memory in bytes for compiled search patterns kept between queries, such as those of `ts_regexp` and `ts_like`, of `LIKE` over an inverted index, and of alternations fused into one pattern. The least recently used patterns are dropped first, and a pattern that a running query uses stays until the query ends. `0` keeps none, so a pattern is compiled again once no running query uses it. | `UBIGINT` | `GLOBAL` | `superuser` | `0` |
| `search_backfill_group_bytes` | How many bytes of existing segments `CREATE INDEX`, and the forms of `ALTER TABLE` that rewrite rows, process before they swap them in and go on to the next group. A group holds whole segments, at least one, so it can be larger than this value. A group needs about twice its size in extra disk space, also when the statement runs in a transaction that stays open after it. `0`, or a value above the table's size, rewrites the table in one step. | `UBIGINT` | `SESSION` | `user` | `1073741824` |
| `segment_docs_max` | The number of rows at which an inverted index on a view starts another segment on disk. `0` sets no row limit. `WITH (segment_docs_max = ...)` overrides it. | `UINTEGER` | `SESSION` | `user` | `0` |
| `segment_memory_max` | Bytes of committed changes a table keeps in memory before it writes them to disk, and the size at which a parallel write, or an inverted index on a view, starts another segment. Below 4 GiB. `WITH (segment_memory_max = ...)` overrides it. See [Write memory](../search/visibility-and-maintenance.md#write-memory). | `UBIGINT` | `SESSION` | `user` | `268435456` |

### AI functions

Secrets, limits and retries of the [AI functions](./sql/functions/ai.md).

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `sdb_ai_allow_insecure_endpoint` | When off, AI functions refuse a secret whose `base_url` uses plain `http://` to a host other than `localhost`, `127.0.0.0/8` or `::1`, since the prompts and the API key would travel unencrypted. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `sdb_ai_embedding_default_secret` | The `openai` secret that `ai_embed` and `ai_similarity` use when a call passes no `secret_name`. Empty means none. | `VARCHAR` | `SESSION` | `superuser` |  |
| `sdb_ai_embedding_max_batch_size` | The most texts that `ai_embed` and `ai_similarity` send in one request. | `UINTEGER` | `SESSION` | `user` | `100` |
| `sdb_ai_max_api_calls_per_query` | The most requests one query may send to the AI provider. `0` sets no limit. | `UINTEGER` | `SESSION` | `user` | `0` |
| `sdb_ai_max_concurrent_requests` | The most AI provider requests one query has open at the same time, over all of its AI function calls. | `UINTEGER` | `SESSION` | `user` | `16` |
| `sdb_ai_max_output_tokens_per_query` | The most output tokens, as the provider counts them, one query may use. It is checked before each request, so requests already sent can go over it. `0` sets no limit. | `UINTEGER` | `SESSION` | `user` | `0` |
| `sdb_ai_max_retries` | How many times a request to the AI provider is sent again after a connection error or an HTTP 408, 429 or 5xx response. | `UINTEGER` | `SESSION` | `user` | `3` |
| `sdb_ai_request_timeout` | How long one AI provider request may take, in seconds. | `UINTEGER` | `SESSION` | `user` | `120` |
| `sdb_ai_retry_initial_delay_ms` | The wait before the first retry of an AI provider request, in milliseconds. Each further retry waits twice as long, up to 60 seconds. A `Retry-After` header in the response sets the wait instead, also up to 60 seconds. | `UINTEGER` | `SESSION` | `user` | `500` |
| `sdb_ai_system_one_default_secret` | The `typesafe` secret that `ai_system_one` uses when a call passes no `secret_name`. Empty means none. | `VARCHAR` | `SESSION` | `superuser` |  |
| `sdb_ai_text_default_secret` | The `openai` secret that the text [AI functions](./sql/functions/ai.md), such as `ai_generate` and `ai_classify`, use when a call passes no `secret_name`. Empty means none. | `VARCHAR` | `SESSION` | `superuser` |  |
| `sdb_ai_throw_on_error` | When on, a failed AI provider request fails the query. Off, its row gets `NULL`. Authentication errors and rejected requests (HTTP 422) always fail the query, and so do not-found errors and an exhausted quota. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `sdb_ai_throw_on_quota_exceeded` | When on, a query that goes over `sdb_ai_max_api_calls_per_query` or `sdb_ai_max_output_tokens_per_query` fails. Off, its remaining rows get `NULL`. | `BOOLEAN` | `SESSION` | `user` | `on` |

### Memory and threads

How much memory and how many threads the server uses.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `allocator_background_threads` | Lets the memory allocator run background threads. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
| `allocator_bulk_deallocation_flush_threshold` | When one release of memory is larger than this, the memory allocator returns its cached free memory to the system. | `VARCHAR` | `GLOBAL` | `superuser` | `512.0 MiB` |
| `allocator_flush_threshold` | When a task's peak memory use is above this, the memory allocator returns its cached free memory to the system as the task ends. | `VARCHAR` | `GLOBAL` | `superuser` | `134217728B` |
| `async_threads` | How many asynchronous tasks, such as reads, one query runs at once. `-1` uses four times the number of CPU cores, at most 256. `0` runs them on the query's own threads. See [`SET`](./sql/statements/set.md#async-threads). | `BIGINT` | `SESSION` | `superuser` | `-1` |
| `block_allocator_memory` | Memory set aside for the block allocator, such as `1GB`. The server never returns it to the system, and the value cannot be lowered. | `VARCHAR` | `GLOBAL` | `superuser` | `0 bytes` |
| `max_temp_directory_size` | The most disk space the files in `temp_directory` may take, such as `100GB`. | `VARCHAR` | `GLOBAL` | `superuser` | `90% of available disk space` |
| `memory_limit` | The most memory the queries of a session may use, such as `10GB`, or a share of the [memory available to the server](#memory-limit), such as `50%`. `SET LOCAL` limits the transaction, `SET GLOBAL memory_limit` the server. | `VARCHAR` | `SESSION` | `user` | `80% of available memory, less on small machines` |
| `operator_memory_limit` | The most memory the sorts and hash tables of one query in the session may use, such as `256MB`. The default, `NULL`, sets no limit, and so does `none`. | `VARCHAR` | `SESSION` | `user` | `NULL` |
| `threads` | The most threads the queries of the session run on; with `SET LOCAL`, of the transaction. `SET GLOBAL threads` sets the size of the server's thread pool. See [`SET`](./sql/statements/set.md#threads). | `BIGINT` | `SESSION` | `user` | the number of CPU cores |

### Storage and checkpointing

The write-ahead log, snapshots and the layout of data on disk.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `default_block_size` | The block size in bytes of tables created afterwards in a database without `BLOCK_SIZE`: a power of two from 16384 to 262144. A table's `WITH (block_size = ...)` overrides it. | `UBIGINT` | `GLOBAL` | `superuser` | `262144` |
| `disabled_compression_methods` | Compression methods that data written afterwards must not use, separated by commas, such as `'fsst,rle'`. | `VARCHAR` | `GLOBAL` | `superuser` |  |
| `fsync_mode` | How changes to database files are synced to storage: `STANDARD`, `FULL` or `NONE`. With `NONE`, a crash of the operating system or the machine can corrupt the database. | `VARCHAR` | `GLOBAL` | `superuser` | `STANDARD` |
| `max_wal_size` | The size of the write-ahead log written since the last snapshot at which the server writes a snapshot and removes the log files it covers, such as `1GB` or `64MB`. It bounds the log on disk and the part of it a restart replays. A snapshot larger than this value raises the threshold to its own size. | `VARCHAR` | `GLOBAL` | `superuser` | `1GB` |
| `row_group_size` | Rows per row group in tables and inverted indexes on views created afterwards. `WITH (row_group_size = ...)` overrides it, and existing ones keep their size. | `UINTEGER` | `SESSION` | `user` | `122880` |
| `storage_block_prefetch` | When storage blocks are read ahead: `REMOTE_ONLY` for remote files, `ALWAYS_PREFETCH` for all files, `NEVER` for none. | `VARCHAR` | `GLOBAL` | `superuser` | `REMOTE_ONLY` |

### Query execution and the optimizer

Planning, join methods and the order of query results.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `approximate_join_order_threshold` | Joins of at least this many tables get an approximate join order. Smaller joins get the best order the optimizer finds. | `UBIGINT` | `SESSION` | `user` | `12` |
| `asof_loop_join_threshold` | An `ASOF` join whose left side has at most this many rows runs as a nested loop join. | `UBIGINT` | `SESSION` | `user` | `64` |
| `default_null_order` | Where `NULL` values sort when `ORDER BY` has no `NULLS FIRST` or `NULLS LAST`: `nulls_first` or `nulls_last`. With `nulls_first_on_asc_last_on_desc` or `nulls_last_on_asc_first_on_desc`, it depends on the direction. `postgres`, `mysql` and `sqlite` sort them as those databases do. | `VARCHAR` | `GLOBAL` | `user` | `NULLS_LAST` |
| `disabled_optimizers` | Optimizer rules to skip, separated by commas, such as `'filter_pushdown,statistics_propagation'`. For debugging; [`sdb_optimizers()`](./system-catalogs/sdb-functions.md#sdb_optimizers) lists the rules. | `VARCHAR` | `SESSION` | `user` |  |
| `dynamic_or_filter_threshold` | The most `OR` filters a hash join generates while the query runs. | `UBIGINT` | `SESSION` | `user` | `50` |
| `enable_optimizer` | Whether queries are optimized. Turn it off only to debug a plan. | `BOOLEAN` | `GLOBAL` | `user` | `on` |
| `explain_output` | Which plans `EXPLAIN` shows: `PHYSICAL_ONLY`, `OPTIMIZED_ONLY` or `ALL`. | `VARCHAR` | `SESSION` | `user` | `PHYSICAL_ONLY` |
| `explain_output_format` | The columns of `EXPLAIN` output. `SERVER` gives one `QUERY PLAN` column, with a row per line of a text plan or a row per plan in other formats. `CLI` gives two columns, key and value. `serenedb shell` and `serenedb psql` print only the plan, whichever shape is set. | `VARCHAR` | `SESSION` | `user` | `SERVER` |
| `filter_reorder` | How freely the optimizer reorders filter conditions that can raise errors. Values: `never`, `safe`, `fast`, `always`. | `VARCHAR` | `SESSION` | `user` | `fast` |
| `late_materialization_lookup_max_rows` | Up to this many rows in a `LIMIT`, top-N or `SAMPLE`, a scan that can find rows by their row ID reads the other columns only for the rows kept, through a `LOOKUP_JOIN`. `0` turns the `LOOKUP_JOIN` off, and `late_materialization_max_rows` applies. | `UBIGINT` | `SESSION` | `user` | `2048` |
| `late_materialization_max_rows` | Up to this many rows in a `LIMIT` or `SAMPLE`, a query reads the remaining columns only for the rows it keeps. | `UBIGINT` | `SESSION` | `user` | `50` |
| `match_recognize_max_states` | The most pattern states `MATCH_RECOGNIZE` explores for one match before it refuses the pattern. `0` sets no limit. | `UBIGINT` | `SESSION` | `user` | `1000000` |
| `max_streaming_buffer_size` | The most bytes a streaming query result buffers, such as `1GB`. | `VARCHAR` | `SESSION` | `user` | `10.0 MiB` |
| `merge_join_threshold` | A join where either side has at most this many rows may run as a merge join. | `UBIGINT` | `SESSION` | `user` | `1000` |
| `nested_loop_join_threshold` | A join where either side has at most this many rows runs as a nested loop join. | `UBIGINT` | `SESSION` | `user` | `5` |
| `order_by_non_integer_literal` | Allows `ORDER BY` with a literal that is not an integer, such as `ORDER BY 'name'`. Such a literal does not change the order. Off, the query fails. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `ordered_aggregate_threshold` | How many rows an ordered aggregate collects before it sorts them. | `UBIGINT` | `SESSION` | `user` | `65536` |
| `partitioned_write_flush_threshold` | How many rows a thread of a write with `PARTITION_BY` collects before it writes them out. | `UBIGINT` | `SESSION` | `user` | `524288` |
| `partitioned_write_max_open_files` | The most files a write with `PARTITION_BY` keeps open before it writes data out. | `UBIGINT` | `SESSION` | `user` | `100` |
| `prefer_range_joins` | Uses range joins for join conditions that mix equality and range comparisons. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `preserve_insertion_order` | Whether the results of queries without `ORDER BY` keep the order of their input, and whether a table stores the rows written to it in the order of their source. Off, rows may come back and be stored in any order; see [Order preservation](./postgresql-compatibility/behavior-differences.md#insertion-order). | `BOOLEAN` | `GLOBAL` | `user` | `off` |
| `read_ahead_depth` | How many scan jobs are prepared ahead of decoding. `-1` picks the number within a memory budget, and `0` turns read-ahead off. | `BIGINT` | `GLOBAL` | `superuser` | `-1` |
| `sdb_job_max_depth` | The most job runs one chain of `EXECUTE JOB` calls may hold, where a job's body runs another job. A run that would go deeper fails. | `UINTEGER` | `GLOBAL` | `superuser` | `16` |
| `standard_vector_size` | The number of rows the engine processes as one vector, fixed when the server is built. | `UBIGINT` | read-only | `superuser` | `2048` |

### Session and PostgreSQL compatibility

Session state, and the settings PostgreSQL clients read or set when they connect.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `application_name` | The name of the client application, shown in `pg_stat_activity`. Clients usually set it when they connect. | `VARCHAR` | `SESSION` | `user` |  |
| `archive_command` | Kept for PostgreSQL clients that read it. It has no effect and cannot be changed. | `VARCHAR` | read-only | `internal` |  |
| `archive_mode` | Kept for PostgreSQL clients that read it. It has no effect and cannot be changed. | `VARCHAR` | read-only | `internal` | `off` |
| `bytea_output` | The output format of `bytea` values: `hex` or `escape`. | `VARCHAR` | `SESSION` | `user` | `hex` |
| `Calendar` | The calendar used to compute the parts of timestamps with time zone, such as `gregorian`. | `VARCHAR` | `SESSION` | `user` | `gregorian` |
| `check_function_bodies` | Whether `CREATE FUNCTION` and `CREATE PROCEDURE` check a body that is given as a string, and `CREATE MACRO` the text of the macro: that it parses, and that the tables, columns and functions it uses exist. Off, the errors come when the function is called. A macro has to parse in any case. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `checkpoint_timeout` | Kept for PostgreSQL clients that read it. It has no effect and cannot be changed; snapshots follow `max_wal_size`. | `INTEGER` | read-only | `internal` | `300` |
| `client_encoding` | The character set encoding of the client. Only `UTF8` is supported. | `VARCHAR` | `SESSION` | `user` | `UTF8` |
| `client_min_messages` | The lowest level of the messages that are sent to the client: `notice`, or `warning` and `error` for fewer. The levels below `notice` (`debug5` to `debug1`, `log`, `info`) are accepted for PostgreSQL compatibility and add nothing. | `VARCHAR` | `SESSION` | `user` | `notice` |
| `data_directory` | The server directory. | `VARCHAR` | read-only | `internal` | the directory the server was started with |
| `DateStyle` | Accepted for PostgreSQL clients, which often set it when they connect. Dates and times print in ISO format, such as `2024-03-01`, whatever the value. | `VARCHAR` | `SESSION` | `user` | `ISO, MDY` |
| `default_table_access_method` | Accepted for PostgreSQL compatibility. Another value gives a warning that it is not enforced. | `VARCHAR` | `SESSION` | `user` | `heap` |
| `default_tablespace` | The [tablespace](./sql/statements/create-tablespace.md) for tables and inverted indexes on views whose `CREATE` names none. Empty uses the tablespace of their database. A tablespace that does not exist is an error. | `VARCHAR` | `SESSION` | `user` |  |
| `default_transaction_deferrable` | Whether the transactions the session starts are `DEFERRABLE`. It has no effect, because only `SERIALIZABLE` transactions could wait. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `default_transaction_isolation` | The [isolation level](./sql/statements/transactions.md#isolation-level) of the transactions the session starts: `repeatable read`, `read committed` or `read uncommitted`. | `VARCHAR` | `SESSION` | `user` | `repeatable read` |
| `default_transaction_read_only` | When on, every transaction the session starts is read-only, also that of a single statement. `BEGIN READ WRITE` opens one that can write. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `errors_as_json` | Makes `serenedb shell` print errors as JSON. Clients over the PostgreSQL protocol get the usual error messages either way. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `extra_float_digits` | How floating-point values print: `1`, and higher values, print the shortest form that reads back exactly; `0` and lower round them. | `INTEGER` | `SESSION` | `user` | `1` |
| `idle_in_transaction_session_timeout` | Accepted for PostgreSQL compatibility. A value other than `0` gives a warning that it is not enforced. | `VARCHAR` | `SESSION` | `user` | `0` |
| `in_hot_standby` | Kept for PostgreSQL clients that read it: always `off`. | `BOOLEAN` | read-only | `internal` | `off` |
| `integer_datetimes` | Kept for PostgreSQL clients that read it: `on`. Setting it gives a warning that it is not enforced. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `IntervalStyle` | Accepted for PostgreSQL clients. Intervals print in the `postgres` style, such as `1 day 02:00:00`, whatever the value. | `VARCHAR` | `SESSION` | `user` | `postgres` |
| `is_superuser` | Whether the user of the session is a superuser. | `BOOLEAN` | read-only | `internal` | depends on the user |
| `lock_configuration` | When on, settings cannot be changed, except the ones `allowed_configs` lists. A login still brings its own: the parameters of the client and the values that `ALTER ROLE` and `ALTER DATABASE` store. `RESET ALL` and `DISCARD ALL` work in a session that has changed none. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
| `lock_timeout` | Accepted for PostgreSQL compatibility. A value other than `0` gives a warning that it is not enforced. | `VARCHAR` | `SESSION` | `user` | `0` |
| `max_execution_time` | The longest a statement may run, in milliseconds. `0` sets no limit. `statement_timeout` sets it too. | `BIGINT` | `SESSION` | `user` | `0` |
| `max_identifier_length` | Kept for PostgreSQL clients that read it. SereneDB keeps longer names in full. | `INTEGER` | read-only | `internal` | `63` |
| `max_index_keys` | Kept for PostgreSQL clients, which read it as the size of index and constraint key arrays such as `pg_index.indkey` and `pg_constraint.conkey`. | `INTEGER` | read-only | `internal` | `32` |
| `max_parallel_workers_per_gather` | Accepted for PostgreSQL compatibility. It has no effect. | `INTEGER` | `SESSION` | `user` | `2` |
| `request.jwt.claims` | The claims of the token the session logged in with, as JSON, which that session cannot change (see [client authentication](../operate/security/client-authentication.md)). After any other login it is `NULL` until set, and may be set, as PostgREST sets it for each request. | `VARCHAR` | `SESSION` | `user` | depends on the login |
| `role` | The current role, as `SET ROLE` sets it. `none` means the user of the session. | `VARCHAR` | `SESSION` | `user` | `none` |
| `row_security` | Accepted for PostgreSQL compatibility. It has no effect. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `sdb_rendering` | How values in text-format results are written. `postgres` writes them as PostgreSQL does, such as `{1,2}` and `t`. `duckdb` writes them as a cast to `VARCHAR` does, such as `[1, 2]` and `true`. Binary-format results do not change, and `COPY` takes its own `RENDERING` option. | `VARCHAR` | `SESSION` | `user` | `postgres` |
| `search_path` | The schemas searched, in order, for names written without a schema, separated by commas. | `VARCHAR` | `SESSION` | `user` | `"$user", public` |
| `server_encoding` | The character set encoding of the server. | `VARCHAR` | read-only | `internal` | `UTF8` |
| `server_version` | The PostgreSQL version the server reports to clients. | `VARCHAR` | read-only | `internal` | `18.6` |
| `server_version_num` | The PostgreSQL version the server reports, as a number. | `INTEGER` | read-only | `internal` | `180006` |
| `session_authorization` | The user of the session, as `SET SESSION AUTHORIZATION` sets it. | `VARCHAR` | `SESSION` | `user` | the user who connected |
| `session_replication_role` | Which triggers fire. `origin` and `local` fire the triggers enabled with `ENABLE TRIGGER`. `replica` fires only those enabled with `ENABLE REPLICA TRIGGER` and skips foreign key checks. Triggers enabled with `ENABLE ALWAYS` fire in every role, and the apply worker of a subscription runs as `replica`. | `VARCHAR` | `SESSION` | `superuser` | `origin` |
| `standard_conforming_strings` | Accepted for PostgreSQL compatibility. Backslashes in `'...'` strings are ordinary characters, and `off` gives a warning that it is not enforced. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `statement_timeout` | Cancels a statement that runs longer than this, with SQLSTATE `57014`, as in PostgreSQL, also while it waits for an object store, an Iceberg catalog, an AI provider or an attached database. `COMMIT` has no limit. A number without a unit is milliseconds; units are `us`, `ms`, `s`, `min`, `h` and `d`. A fraction is rounded to whole units of the next smaller one: `1.51h` is `91min`. `0` turns the timeout off. It also sets `max_execution_time` at the same scope. | `VARCHAR` | `SESSION` | `user` | `0` |
| `synchronize_seqscans` | Accepted for PostgreSQL compatibility. It has no effect. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `TimeZone` | The time zone used to show and read timestamps with time zone. | `VARCHAR` | `SESSION` | `user` | `Etc/UTC` |
| `transaction_deferrable` | Whether the current transaction is `DEFERRABLE`, which has no effect. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `transaction_isolation` | The isolation level of the current transaction. | `VARCHAR` | `SESSION` | `user` | `repeatable read` |
| `transaction_read_only` | Whether the current transaction is read-only. In a transaction block it can be set until the first query, and turned on also later. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `transaction_timeout` | Accepted for PostgreSQL compatibility. A value other than `0` gives a warning that it is not enforced. | `VARCHAR` | `SESSION` | `user` | `0` |
| `xmloption` | Whether text cast to `xml`, and the argument of `xml_is_well_formed`, must be an XML `document` or may be `content`. | `VARCHAR` | `SESSION` | `user` | `content` |

The `SET` lines at the top of a `pg_dump` script all work.

### Settings that tune PostgreSQL

These settings tune PostgreSQL's planner, memory and durability. SereneDB accepts them, so that scripts written for PostgreSQL run, and nothing else happens: `SET` checks and stores the value as PostgreSQL does, and `SHOW` returns it. The settings above do the work here, such as `memory_limit`, `threads`, `disabled_optimizers` and `fsync_mode`.

| Area | Settings and their defaults |
| --- | --- |
| Planner methods | `enable_async_append` (`on`), `enable_bitmapscan` (`on`), `enable_distinct_reordering` (`on`), `enable_gathermerge` (`on`), `enable_group_by_reordering` (`on`), `enable_hashagg` (`on`), `enable_hashjoin` (`on`), `enable_incremental_sort` (`on`), `enable_indexonlyscan` (`on`), `enable_indexscan` (`on`), `enable_material` (`on`), `enable_memoize` (`on`), `enable_mergejoin` (`on`), `enable_nestloop` (`on`), `enable_parallel_append` (`on`), `enable_parallel_hash` (`on`), `enable_partition_pruning` (`on`), `enable_partitionwise_aggregate` (`off`), `enable_partitionwise_join` (`off`), `enable_presorted_aggregate` (`on`), `enable_self_join_elimination` (`on`), `enable_seqscan` (`on`), `enable_sort` (`on`), `enable_tidscan` (`on`) |
| Planner costs | `cpu_index_tuple_cost` (`0.005`), `cpu_operator_cost` (`0.0025`), `cpu_tuple_cost` (`0.01`), `effective_cache_size` (`4GB`), `jit_above_cost` (`100000`), `jit_inline_above_cost` (`500000`), `jit_optimize_above_cost` (`500000`), `min_parallel_index_scan_size` (`512kB`), `min_parallel_table_scan_size` (`8MB`), `parallel_setup_cost` (`1000`), `parallel_tuple_cost` (`0.1`), `random_page_cost` (`4`), `seq_page_cost` (`1`) |
| Other planner options | `constraint_exclusion` (`partition`), `cursor_tuple_fraction` (`0.1`), `default_statistics_target` (`100`), `from_collapse_limit` (`8`), `jit` (`on`), `join_collapse_limit` (`8`), `plan_cache_mode` (`auto`), `recursive_worktable_factor` (`10`) |
| Genetic query optimizer | `geqo` (`on`), `geqo_effort` (`5`), `geqo_generations` (`0`), `geqo_pool_size` (`0`), `geqo_seed` (`0`), `geqo_selection_bias` (`2`), `geqo_threshold` (`12`) |
| Memory | `gin_pending_list_limit` (`4MB`), `hash_mem_multiplier` (`2`), `logical_decoding_work_mem` (`64MB`), `maintenance_work_mem` (`64MB`), `temp_buffers` (`8MB`), `vacuum_buffer_usage_limit` (`2MB`), `work_mem` (`4MB`) |
| Disk and I/O | `backend_flush_after` (`0`), `effective_io_concurrency` (`16`), `file_copy_method` (`copy`), `io_combine_limit` (`128kB`), `maintenance_io_concurrency` (`16`) |
| Worker processes | `max_parallel_maintenance_workers` (`2`), `max_parallel_workers` (`8`), `parallel_leader_participation` (`on`) |
| Write-ahead log and durability | `commit_delay` (`0`), `commit_siblings` (`5`), `synchronous_commit` (`on`), `wal_compression` (`off`), `wal_init_zero` (`on`), `wal_recycle` (`on`), `wal_skip_threshold` (`2MB`) |
| Vacuum | `vacuum_cost_delay` (`0`), `vacuum_cost_limit` (`200`), `vacuum_cost_page_dirty` (`20`), `vacuum_cost_page_hit` (`1`), `vacuum_cost_page_miss` (`2`), `vacuum_failsafe_age` (`1600000000`), `vacuum_freeze_min_age` (`50000000`), `vacuum_freeze_table_age` (`150000000`), `vacuum_max_eager_freeze_failure_rate` (`0.03`), `vacuum_multixact_failsafe_age` (`1600000000`), `vacuum_multixact_freeze_min_age` (`5000000`), `vacuum_multixact_freeze_table_age` (`150000000`), `vacuum_truncate` (`on`) |

Setting `commit_delay`, `wal_compression`, `wal_init_zero` or `wal_recycle` takes a superuser, as in PostgreSQL.

`lc_messages`, `lc_monetary`, `lc_numeric` and `lc_time` take only locales that print messages, amounts, numbers and dates the way SereneDB does: `C.UTF-8`, which is the default, `C` and `POSIX`, and except for `lc_monetary` also `en_US.UTF-8`. Another one fails with `invalid value for parameter`. Setting `lc_messages` takes a superuser.

PostgreSQL settings missing from this page, such as `deadlock_timeout` or `shared_buffers`, do not exist in SereneDB: `SET` and `SHOW` fail with `unrecognized configuration parameter`.

### Logical replication

Server-wide settings of [subscriptions](./sql/statements/create-subscription.md). A change also applies to running subscriptions.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `max_logical_replication_workers` | How many logical replication workers run at the same time. Each subscription's apply worker and each table synchronization worker takes one. A subscription that finds none free logs `out of logical replication worker slots` and waits until one frees; a table synchronization copies with the workers it can get, or in its apply worker. Unlike in PostgreSQL, a change applies without a restart: running workers keep their slots, and the new limit decides which waiting or new worker starts. `0` starts none. | `UINTEGER` | `GLOBAL` | `superuser` | Half of what the server's thread pool can block without starving queries: (1024 − CPU cores − 1) / 2 |
| `max_sync_workers_per_subscription` | How many tables one subscription copies at the same time during its initial synchronization. Each copy uses its own connection to the publisher. | `UINTEGER` | `GLOBAL` | `superuser` | `2` |
| `wal_receiver_status_interval` | How often a subscription reports its position to the publisher. A number without a unit is seconds; units are `us`, `ms`, `s`, `min`, `h` and `d`. `0` turns the reports off. | `VARCHAR` | `GLOBAL` | `superuser` | `10s` |
| `wal_receiver_timeout` | A subscription whose publisher sends nothing for this long drops the connection and connects again. A number without a unit is milliseconds. `0` turns the timeout off. | `VARCHAR` | `GLOBAL` | `superuser` | `1min` |
| `wal_retrieve_retry_interval` | How long a failed subscription waits before it connects again. A number without a unit is milliseconds. | `VARCHAR` | `GLOBAL` | `superuser` | `5s` |

<a id="secrets-manager"></a>

### Security

Authentication, [secrets](./sql/statements/create-secret.md), and what queries may reach outside the server.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `allow_asterisks_in_http_paths` | Allows `*` in the paths of HTTP URLs that queries read. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `allow_unredacted_secrets` | Allows secrets to be shown without redaction. It cannot change while the server runs. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
| `enable_external_access` | Whether queries may reach files and other state outside the server, such as with `COPY` or `read_csv`. Off, the server's own databases, tables, indexes and existing tablespaces keep working, as do `COPY ... FROM STDIN` and `COPY ... TO STDOUT`, and `CREATE TABLESPACE` is refused for a location outside `allowed_directories`. Once it is off, it cannot be turned on again while the server runs. | `BOOLEAN` | `GLOBAL` | `superuser` | `on` |
| `createrole_self_grant` | When a role with `CREATEROLE` creates a role, also grant the created role to its creator with these options: `set`, `inherit` or both, separated by commas. Empty grants only the `ADMIN OPTION` every creator gets. See [Grantors](../operate/security/role-membership.md#grantors). | `VARCHAR` | `SESSION` | `user` |  |
| `hba` | The host-based authentication rules, in `pg_hba.conf` syntax, as one string with one rule per line; the first rule that matches applies. A change applies to connections opened afterwards. A rule that lets the `postgres` superuser in over local and loopback connections always comes first, so a bad rule set cannot lock it out. Empty restores the default, SCRAM authentication for every role. | `VARCHAR` | `GLOBAL` | `superuser` |  |
| `password_encryption` | How `CREATE ROLE` and `ALTER ROLE` store a password given in clear text: `scram-sha-256` stores a SCRAM-SHA-256 verifier, and `md5` stores an MD5 hash, which only `md5` authentication accepts. A password given already hashed is stored as it is. | `VARCHAR` | `SESSION` | `user` | `scram-sha-256` |
| `scram_iterations` | The iteration count of the SCRAM-SHA-256 verifiers created for passwords. | `INTEGER` | `SESSION` | `user` | `4096` |
| `sdb_ident` | User name maps, in `pg_ident.conf` syntax, as one string with one `map system-user role` line per mapping. The `map` option of the `ident`, `peer`, `cert`, `oauth` and `jwt` rules of `hba` uses them. A change applies to connections opened afterwards, and the maps are kept in `pg_ident.conf` in the server directory or in the file `--ident_config` names. Empty removes every map. | `VARCHAR` | `GLOBAL` | `superuser` |  |

### Logging, metrics and profiling

What the server records about its queries and about itself. [Logging](../operate/logging.md) explains the logger.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `enable_logging` | Turns the [logger](../operate/logging.md) on. | `BOOLEAN` | `GLOBAL` | `superuser` | `1` |
| `enable_profiling` | Turns profiling on and sets the format of the profile. Values: `query_tree`, `query_tree_optimizer`, `json`, `text`, `html`, `graphviz`, `yaml`, `mermaid`, `compact`, `no_output`. The default, `NULL`, leaves profiling off. | `VARCHAR` | `SESSION` | `user` | `NULL` |
| `enable_progress_bar` | Tracks the progress of long queries, so that `enable_progress_bar_print` can print it. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `enable_progress_bar_print` | Prints a progress bar for long queries to the standard output of the `serened` process when `enable_progress_bar` is on. The client does not receive it. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `logging_level` | The lowest level of messages the logger records: `TRACE`, `DEBUG`, `INFO`, `WARNING`, `ERROR` or `FATAL`. | `VARCHAR` | `GLOBAL` | `superuser` | `INFO` |
| `logging_mode` | Which messages the logger records: `LEVEL_ONLY` by level, `ENABLE_SELECTED` only the types in `enabled_log_types`, `DISABLE_SELECTED` all except the types in `disabled_log_types`. | `VARCHAR` | `GLOBAL` | `superuser` | `LEVEL_ONLY` |
| `logging_storage` | Where the logger writes messages: `stdout`, `memory` or `file`. | `VARCHAR` | `GLOBAL` | `superuser` | `stdout` |
| `profiling_coverage` | Which statements are profiled: `SELECT` for `SELECT` statements only, `ALL` for every statement. | `VARCHAR` | `SESSION` | `user` | `SELECT` |
| `profiling_output` | A file on the server the profile is written to; each query overwrites it. Empty writes the profile to the standard error of the `serened` process, and the client receives nothing. The name ends in `.txt` or in the extension of the format. A file the server creates for it gets the mode `0666` less the umask of `serened`, such as `0644`, so other users of the machine may read it. | `VARCHAR` | `SESSION` | `superuser` |  |
| `profiling_renderer_settings` | Options for the renderer of the profile, as a map such as `{'max_extra_lines': 100}`. Options the renderer does not know are ignored. | `MAP(VARCHAR, VARCHAR)` | `SESSION` | `user` | `{}` |
| `progress_bar_time` | How long a query runs, in milliseconds, before its progress bar is printed. | `BIGINT` | `SESSION` | `user` | `2000` |
| `sdb_job_history_size` | How many recent job runs, over all jobs, `sdb_job_runs()` returns; the oldest run is dropped first. `0` keeps none. | `UBIGINT` | `GLOBAL` | `superuser` | `1024` |
| `sdb_merges_history_size` | How many recent merges, over all tables and inverted indexes on views of every database, [`sdb_merges_history`](../search/visibility-and-maintenance.md#sdb-merges) returns; the oldest merge is dropped first. `0` keeps none. | `UBIGINT` | `GLOBAL` | `superuser` | `256` |
| `sdb_reindex_history_size` | How many recent `REINDEX` passes, over all indexes, `sdb_reindex_runs()` returns; the oldest pass is dropped first. `0` keeps none. | `UBIGINT` | `GLOBAL` | `superuser` | `1024` |
| `sdb_stack_trace_timeout` | How long `sdb_stack_trace()` waits for each thread to report its stack, in milliseconds, from 1 to 10000. A thread that does not report in time is returned without frames. | `UINTEGER` | `SESSION` | `user` | `100` |
| `tracked_metrics` | The metrics the profiler collects, as glob patterns such as `['query.*', 'optimizer.*']`. | `VARCHAR[]` | `SESSION` | `user` | `[*]` |

### Files, object stores and caching

Local paths, remote object stores and the external file cache.

Requests to an object store go through `http_proxy`, `azure_http_proxy` for Azure, or the `http_proxy` of the secret that the path uses. So do the requests that fetch credentials from a public endpoint: AWS STS and SSO, Microsoft Entra ID and Google's OAuth token endpoint. The metadata endpoints of the machine or container that the server runs on are reached directly: the EC2 instance metadata service, ECS and EKS container credentials, Azure managed identity and the GCE metadata server.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `azure_account_name` | The Azure storage account name. When it is set, credentials are detected automatically. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `azure_context_caching` | Has no effect. | `BOOLEAN` | `SESSION` | `superuser` | `1` |
| `azure_credential_chain` | Azure credential providers to try in order, separated by `;`, such as `'cli;workload_identity;managed_identity;env'`. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `azure_endpoint` | The Azure endpoint used with the Azure credential providers. | `VARCHAR` | `SESSION` | `superuser` | `blob.core.windows.net` |
| `azure_http_proxy` | The proxy for Azure requests, login included. Without a value, the `HTTP_PROXY` environment variable of the server applies, if it is set. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `azure_http_stats` | Adds HTTP statistics of Azure Storage requests to `EXPLAIN ANALYZE`. | `BOOLEAN` | `SESSION` | `superuser` | `0` |
| `azure_proxy_password` | The password for the Azure HTTP proxy. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `azure_proxy_user_name` | The user name for the Azure HTTP proxy. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `azure_read_buffer_size` | The size of the read buffer for Azure reads, in bytes. | `UBIGINT` | `SESSION` | `superuser` | `8388608` |
| `azure_storage_connection_string` | The Azure connection string, used to authenticate and configure Azure requests. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `azure_write_block_size` | The size in bytes of each block of a Blob or DFS write, at most 4000 MiB; `0` restores the default of 8 MiB. A blob holds at most 50,000 blocks, so a file larger than 50,000 times this size needs a larger value. | `UBIGINT` | `SESSION` | `superuser` | `8388608` |
| `azure_write_blocks_in_flight` | How many blocks of one blob write are uploaded at the same time, on background threads. `1` uploads each block from the write that fills it. | `UBIGINT` | `SESSION` | `superuser` | `20` |
| `azure_write_staged_blocks_per_commit` | How many blocks a write uploads before it commits the blocks written so far. `0` commits only when the file is closed. Other values make partial writes visible sooner and cost more requests. | `UBIGINT` | `SESSION` | `superuser` | `0` |
| `ca_cert_file` | The path of a certificate file to trust, for servers with self-signed certificates. | `VARCHAR` | `SESSION` | `superuser` |  |
| `cache_local_files` | Whether the external file cache also caches local files. It always caches remote files. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
| `enable_server_cert_verification` | Has no effect; `enable_curl_server_cert_verification` turns certificate verification off. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `external_file_cache_local_max_block_size` | The size in bytes of the pieces a long read of a cached local file is split into. The pieces are fetched in parallel. | `UBIGINT` | `GLOBAL` | `superuser` | `4194304` |
| `external_file_cache_min_memory` | The memory the external file cache keeps for remote files when queries need memory, such as `1GB`. Below it, queries spill to the temporary directory first. | `VARCHAR` | `GLOBAL` | `superuser` | 5% of the server's `memory_limit` |
| `external_file_cache_remote_max_block_size` | The size in bytes of the pieces a long read of a remote file, such as over HTTP or S3, is split into. The pieces are fetched in parallel. | `UBIGINT` | `GLOBAL` | `superuser` | `4194304` |
| `external_file_cache_remote_min_block_size` | The size in bytes, from 32 KB to 256 KB, of the blocks the external file cache keeps of the files it caches. Reads are rounded out to whole blocks, so that small reads do not each cost a request. | `UBIGINT` | `GLOBAL` | `superuser` | `131072` |
| `external_file_cache_spill` | Whether blocks of remote files that leave the external file cache keep a copy in the temporary directory, up to `external_file_cache_spill_size`. The copy is read back from there on the next access. | `BOOLEAN` | `GLOBAL` | `superuser` | `on` |
| `external_file_cache_spill_size` | The disk space those copies may take in the temporary directory, such as `50GB`. `0` drops the blocks. | `VARCHAR` | `GLOBAL` | `superuser` | `max_temp_directory_size` |
| `extra_http_headers` | HTTP headers added to every request, as a map. | `MAP(VARCHAR, VARCHAR)` | `GLOBAL` | `superuser` | `{}` |
| `file_search_path` | Directories, separated by commas, searched for files that queries name with a relative path. | `VARCHAR` | `SESSION` | `superuser` |  |
| `force_download` | Downloads a whole file before reading it. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `gcs_user_project` | The Google Cloud project billed for requester-pays buckets. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `hf_endpoint` | The Hugging Face Hub that `hf://` paths read from, for a mirror or a private Hub. Empty means the `HF_ENDPOINT` environment variable, else `https://huggingface.co`. | `VARCHAR` | `SESSION` | `superuser` |  |
| `hf_max_per_page` | For debugging: the most items a list request to Hugging Face returns. `0` sets no limit. | `UBIGINT` | `SESSION` | `superuser` | `0` |
| `home_directory` | The directory that `~` stands for in file paths. | `VARCHAR` | `SESSION` | `superuser` |  |
| `http_client_pool_capacity` | The most idle HTTP connections the server keeps open for reuse; past it, the connection idle the longest closes. Without a value, it is the larger of twice the number of CPU cores, at least 16 and at most 256, and `async_threads`, at most an eighth of the server's limit of open files. | `BIGINT` | `GLOBAL` | `superuser` | automatic |
| `http_connect_timeout_ms` | How long connecting to an HTTP server, TLS included, may take before the request is retried, in milliseconds; `0` sets no limit. It is never longer than `http_timeout`. | `UBIGINT` | `SESSION` | `superuser` | `2000` |
| `http_keep_alive` | Keeps HTTP connections open between requests. Turning it off can help with connection failures. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `http_proxy` | The host of the HTTP proxy. | `VARCHAR` | `GLOBAL` | `superuser` |  |
| `http_proxy_password` | The password for the HTTP proxy. | `VARCHAR` | `GLOBAL` | `superuser` |  |
| `http_proxy_username` | The user name for the HTTP proxy. | `VARCHAR` | `GLOBAL` | `superuser` |  |
| `http_retries` | How many times an HTTP request is retried after an I/O error. | `UBIGINT` | `SESSION` | `superuser` | `3` |
| `http_retry_backoff` | The factor by which the wait before each further HTTP retry grows. | `FLOAT` | `SESSION` | `superuser` | `4` |
| `http_retry_wait_ms` | The wait before an HTTP retry, in milliseconds. | `UBIGINT` | `SESSION` | `superuser` | `100` |
| `http_timeout` | The timeout of HTTP reads, writes and connections, in seconds; `0` sets none. A ranged read may take this long plus one second for each MiB it asks for. | `UBIGINT` | `SESSION` | `superuser` | `30` |
| `httpfs_enable_credential_refresh` | When S3 refuses a request because of its credentials, reload them, refresh the secret where it supports that, and retry the request once. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `s3_access_key_id` | The access key ID for S3. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `s3_allow_recursive_globbing` | Expands globs on S3 and similar stores with a recursive listing. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `s3_enable_deprecated_url_parameters` | Reads settings from the parameters of S3, GCS and R2 URLs, see [Credentials in URLs](../data/object-storage/credentials.md#credentials-in-urls). `NULL` leaves them off; `false` turns them off for good, and the setting can't change again while the server runs. | `BOOLEAN` | `GLOBAL` | `superuser` | `NULL` |
| `s3_endpoint` | The S3 endpoint, for S3-compatible stores. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `s3_kms_key_id` | The AWS KMS key ID for server-side encryption of uploads. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `s3_list_concurrency` | The most `LIST` requests sent at the same time to expand an S3 glob. The number also stays at most `async_threads` + 1, and it drops when the store throttles requests. | `UBIGINT` | `SESSION` | `superuser` | `256` |
| `s3_region` | The S3 region. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `s3_requester_pays` | Sends S3 requests in requester-pays mode. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `s3_secret_access_key` | The secret access key for S3. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `s3_session_token` | The session token for S3. | `VARCHAR` | `SESSION` | `superuser` | `NULL` |
| `s3_upload_checksum` | Sends the CRC32C of every S3 upload, which the store checks against the bytes it receives and keeps with the object. Turn it off for stores that refuse checksums. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `s3_uploader_max_filesize` | The largest file written to S3. It must be above zero, fit in `s3_uploader_max_parts_per_file` parts and stay within the provider's largest object size. | `VARCHAR` | `SESSION` | `superuser` | `80GB` |
| `s3_uploader_max_parts_per_file` | The most parts of one S3 upload, from 1 to 10000. | `UBIGINT` | `SESSION` | `superuser` | `10000` |
| `s3_uploader_parts_in_flight` | How many parts of one S3 multipart upload are sent at the same time, on background threads. `1` sends each part from the write that fills it. | `UBIGINT` | `SESSION` | `superuser` | `20` |
| `s3_url_compatibility_mode` | Turns off globs and query parameters in S3 URLs. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `s3_url_scheme_aliases` | More URL schemes read as S3, such as `['oss', 'cos']`. Secrets for these schemes need an explicit `SCOPE`. It takes a value only for the whole server, so `SET SESSION` and `SET LOCAL` fail. | `VARCHAR[]` | `GLOBAL` | `superuser` | `[]` |
| `s3_url_style` | The S3 URL style: `vhost` or `path`. | `VARCHAR` | `SESSION` | `superuser` | `vhost` |
| `s3_use_ssl` | Uses HTTPS for S3 requests. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `s3_version_id_pinning` | Pins each S3 read to one version of the object, so that a file that changes during a query is read consistently. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `temp_directory` | The directory for data of queries and rows of temporary tables that do not fit in memory. | `VARCHAR` | `GLOBAL` | `superuser` | `temp` in the server directory, or the `--temp_directory` flag |

### Database connectors

Settings of the [PostgreSQL](../integrations/databases/postgresql.md) and [ClickHouse](../integrations/databases/clickhouse.md) connectors. ClickHouse requests go over HTTP and follow the HTTP settings, see [ClickHouse connection options](../integrations/databases/clickhouse.md#clickhouse-connection-options).

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `ch_experimental_filter_pushdown` | Sends filters to ClickHouse. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `ch_order_pushdown` | Sends `ORDER BY` and `LIMIT` to ClickHouse. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `ch_statement_timeout_millis` | The longest a ClickHouse query may run, in milliseconds. `0` and the default, `NULL`, set no limit. | `UBIGINT` | `SESSION` | `superuser` | `NULL` |
| `pg_experimental_filter_pushdown` | Sends filters to PostgreSQL. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `pg_idle_in_transaction_timeout_millis` | The `idle_in_transaction_session_timeout`, in milliseconds, set on the connections that scan PostgreSQL. | `UINTEGER` | `SESSION` | `superuser` | `NULL` |
| `pg_null_byte_replacement` | A character that replaces NULL bytes in strings written to PostgreSQL. | `VARCHAR` | `SESSION` | `user` | `NULL` |
| `pg_numeric_nan_as_null` | Reads a PostgreSQL `numeric` NaN as `NULL`. Off, reading it fails. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `pg_order_pushdown` | Sends `ORDER BY` and `LIMIT` to PostgreSQL. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `pg_pages_per_task` | How many pages of a PostgreSQL table one scan task reads. | `UBIGINT` | `SESSION` | `user` | `1000` |
| `pg_statement_timeout_millis` | The `statement_timeout`, in milliseconds, set on the connections that scan PostgreSQL. | `UINTEGER` | `SESSION` | `superuser` | `NULL` |
| `pg_use_ctid_scan` | Splits the scan of a PostgreSQL table into parallel parts by `ctid`. | `BOOLEAN` | `SESSION` | `user` | `on` |

### File formats

Defaults for reading and writing files, such as CSV, Parquet and Iceberg files.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `arrow_large_buffer_size` | Exports strings and blobs to Arrow with large buffers, which have 64-bit offsets. UUIDs and bit strings get them too. | `BOOLEAN` | `GLOBAL` | `user` | `off` |
| `arrow_lossless_conversion` | Exports a type that has no matching Arrow type with an Arrow extension type that names it. | `BOOLEAN` | `GLOBAL` | `user` | `off` |
| `arrow_output_list_view` | Exports `LIST` columns to Arrow in the `ListView` layout. | `BOOLEAN` | `GLOBAL` | `user` | `off` |
| `arrow_output_version` | The Arrow format version of exports, from `1.0` to `1.5`. | `VARCHAR` | `GLOBAL` | `user` | `1.0` |
| `binary_as_string` | Reads binary columns of Parquet files as strings. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `csv_sniff_rows_per_file` | How many rows of each CSV file after the first one of a scan are read to check the file against the scan's schema and find its header, from 1 to 2048. Fewer rows make a scan of many small files faster; a row further down that does not fit is then reported while the file is read. | `UBIGINT` | `SESSION` | `superuser` | `2048` |
| `iceberg_default_format_version` | The Iceberg format version of a table created without a `format-version` property: `2` or `3`. | `UBIGINT` | `SESSION` | `user` | `2` |
| `iceberg_equality_delete_fast_filter` | Uses a faster method for Iceberg equality deletes on columns of byte-comparable types. Other types, and all types when it is off, use the general method. | `BOOLEAN` | `GLOBAL` | `superuser` | `on` |
| `iceberg_logging_post_body_truncate_limit` | The most characters of a REST catalog request body included in Iceberg log messages. A longer body ends in `... (truncated)`, and `0` leaves the body out. | `UBIGINT` | `SESSION` | `superuser` | `10000` |
| `iceberg_metadata_log_clock_skew_ms` | The clock skew allowed when `iceberg_use_metadata_log` is on, in milliseconds: table metadata up to this much later than the start of the transaction counts as visible. `0` compares the times exactly. | `BIGINT` | `GLOBAL` | `superuser` | `0` |
| `iceberg_use_metadata_log` | Reads each Iceberg table as of the start of the transaction, using the table's metadata log, for snapshot isolation. A table without a metadata log then fails to read at an older start. Off, a transaction reads the latest table metadata it finds. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
| `iceberg_use_server_side_scan_planning` | Lets the REST catalog plan Iceberg scans, where it supports that. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `json_geometry_format` | How `GEOMETRY` values are written to JSON: `wkt` as Well-Known Text, `geojson` as GeoJSON geometry objects. `COPY ... TO ... (FORMAT GEOJSON)` always writes GeoJSON. | `VARCHAR` | `SESSION` | `user` | `wkt` |
| `json_strict_paths` | Whether the JSON functions that take a path, such as `->`, `->>` and `json_extract`, check the whole document. Off, they read only the keys on the way and return the value the path leads to as written, so an error elsewhere in the document goes unnoticed. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `parquet_metadata_cache` | Caches the metadata of Parquet files, which helps when the same files are read many times. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `parquet_prefetch_column_gap` | The gap in bytes below which neighboring Parquet reads are merged into one. With the default, `NULL`, the server adapts it. | `UBIGINT` | `SESSION` | `user` | `NULL` |
| `unsafe_enable_version_guessing` | Finds the latest metadata version of an Iceberg table that has no version hint by listing its files. This can read a version that was never committed. | `BOOLEAN` | `SESSION` | `superuser` | `off` |

### Debugging and unsafe options

For tests and diagnosis only. Several of them can corrupt data.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `__iceberg_unsafe_struct_null_default_interp` | For testing: reads a `NULL` default of an Iceberg `STRUCT` field as an empty struct whose fields take their own defaults. The only value accepted other than `NULL` is `'{}'`. | `VARCHAR` | `GLOBAL` | `superuser` | `NULL` |
| `disable_parquet_prefetching` | Turns off read-ahead in the Parquet reader. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `disable_timestamptz_casts` | Turns off casts from `TIMESTAMP` to `TIMESTAMPTZ`. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `force_compression` | The compression method data written afterwards must use where it can, such as `bitpacking`. `auto` lets the server choose. | `VARCHAR` | `GLOBAL` | `superuser` | `auto` |
| `force_download_threshold` | Downloads files smaller than this many bytes in full before reading them. | `UBIGINT` | `SESSION` | `superuser` | `0` |
| `iceberg_test_force_token_expiry` | For testing: makes the OAuth2 tokens of Iceberg catalogs expire, to exercise their automatic refresh. | `BOOLEAN` | `SESSION` | `superuser` | `off` |
| `iceberg_unsafe_skip_puffin_verification` | Skips the structure check of Puffin deletion vector files, to read the invalid files some other Iceberg writers produce. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
| `unsafe_disable_etag_checks` | Turns off the check that the ETag of a remote file stays the same while it is read, and since it was [indexed](../search/views.md#materializing-real-columns). | `BOOLEAN` | `SESSION` | `superuser` | `off` |

### Other

Settings that fit none of the groups above.

| Name | Description | Type | Scope | Context | Default value |
| --- | --- | --- | --- | --- | --- |
| `allowed_configs` | Settings that can still be changed while `lock_configuration` is on. | `VARCHAR[]` | `GLOBAL` | `superuser` | `[]` |
| `allowed_directories` | Directories, or path prefixes, that queries may access while `enable_external_access` is off. It cannot change once `enable_external_access` is off. | `VARCHAR[]` | `GLOBAL` | `superuser` | `[]` |
| `allowed_paths` | Files that queries may access while `enable_external_access` is off. It cannot change once `enable_external_access` is off. | `VARCHAR[]` | `GLOBAL` | `superuser` | `[]` |
| `auto_fallback_to_full_download` | Lets a remote read fall back to downloading the whole file where it can. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `catalog_error_max_schemas` | The most schemas searched for "did you mean" suggestions in an error about a missing object. | `UBIGINT` | `GLOBAL` | `user` | `100` |
| `default_collation` | The collation of text comparisons that name none, such as `nocase`. | `VARCHAR` | `GLOBAL` | `user` |  |
| `default_order` | The sort direction when `ORDER BY` names none: `ASC` or `DESC`, also written `ASCENDING` or `DESCENDING`. | `VARCHAR` | `GLOBAL` | `user` | `ASCENDING` |
| `disabled_log_types` | Log types the logger skips when `logging_mode` is `DISABLE_SELECTED`. | `VARCHAR` | `GLOBAL` | `superuser` |  |
| `enable_curl_server_cert_verification` | Verifies the certificates of HTTPS servers; a secret's `VERIFY_SSL` overrides it for its paths. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `enable_external_file_cache` | Caches data of external files, such as Parquet files, in memory. | `BOOLEAN` | `GLOBAL` | `superuser` | `on` |
| `enable_geoparquet_conversion` | Reads and writes geometry columns of Parquet files as GeoParquet. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `enable_global_s3_configuration` | Reads AWS credentials from the environment variables of the server. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `enable_http_metadata_cache` | Caches the metadata of HTTP files, such as their size, for the whole server. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
| `enabled_log_types` | Log types the logger records when `logging_mode` is `ENABLE_SELECTED`. | `VARCHAR` | `GLOBAL` | `superuser` |  |
| `external_threads` | The number of threads outside the server's own pool that run its tasks: always `0`. | `UBIGINT` | read-only | `internal` | `0` |
| `geometry_always_xy` | Reads coordinates as x and y whatever axis order the coordinate reference system defines, such as latitude first. | `BOOLEAN` | `SESSION` | `user` | `NULL` |
| `httpfs_connection_caching` | Keeps HTTP connections open between requests to the same server. Off, every request opens its own connection. | `BOOLEAN` | `GLOBAL` | `superuser` | `on` |
| `ieee_floating_point_ops` | Follows IEEE 754 for floating-point math. Dividing by zero returns `Infinity`, `-Infinity` or `NaN`, and functions such as `ln` and `sqrt` return `NaN` or an infinity for an argument outside their domain. Off, these fail. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `ignore_unknown_crs` | Ignores unknown coordinate reference systems when geometry types are created or geospatial data is imported. | `BOOLEAN` | `SESSION` | `user` | `off` |
| `integer_division` | Whether `/` between two integers divides as integers. On, `5 / 2` is `2`. | `BOOLEAN` | `SESSION` | `user` | `on` |
| `integer_overflow` | What integer `+`, `-`, `*` and unary minus do when the result does not fit its type. `ERROR` raises an error, and `WRAP` keeps the low bits of the result. | `VARCHAR` | `SESSION` | `user` | `ERROR` |
| `merge_http_secret_into_s3_request` | Adds the parameters of an `http` secret to S3 requests. | `BOOLEAN` | `SESSION` | `superuser` | `on` |
| `perfect_ht_threshold` | The key width in bits, from 0 to 32, up to which a `GROUP BY` may use a perfect hash table. | `UBIGINT` | `SESSION` | `user` | `12` |
| `pin_threads` | Whether threads are pinned to CPU cores on Linux: `on`, `off`, or `auto` to pin them on machines with more than 64 cores. | `VARCHAR` | `GLOBAL` | `superuser` | `auto` |
| `pivot_filter_threshold` | Up to this many pivot values, `PIVOT` uses filtered aggregates. Above it, it uses a dedicated operator. | `UBIGINT` | `SESSION` | `user` | `20` |
| `pivot_limit` | The most columns one `PIVOT` may produce. | `UBIGINT` | `SESSION` | `user` | `100000` |
| `schema` | The schema for names written without one, the same as setting `search_path` to that schema alone. | `VARCHAR` | `SESSION` | `user` | `public` |
| `validate_external_file_cache` | How the external file cache checks that cached data is still current. `VALIDATE_ALL` checks every entry, `VALIDATE_REMOTE` only those of remote files, and `NO_VALIDATION` none. | `VARCHAR` | `GLOBAL` | `superuser` | `VALIDATE_ALL` |
| `variant_minimum_shredding_size` | The row group size from which `VARIANT` columns are shredded. `-1` turns shredding off. The default is about a quarter of the default `row_group_size`. | `BIGINT` | `GLOBAL` | `superuser` | `30000` |
| `warnings_as_errors` | Makes a statement fail when it gives a warning; the server's own warnings are only recorded. | `BOOLEAN` | `GLOBAL` | `superuser` | `off` |
