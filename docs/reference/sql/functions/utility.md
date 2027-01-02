---
redirect_from:
    - /docs/sql/functions/utility
    - /docs/cookbook/sql_features/query_and_query_table_functions
    - /docs/guides/sql_features/query_and_query_table_functions
    - /docs/preview/guides/sql_features/query_and_query_table_functions
    - /docs/stable/guides/sql_features/query_and_query_table_functions
title: Utility functions
description: Replace NULLs, hash values, generate UUIDs, read sequences and settings, and run SQL built from strings with query and query_table.
sidebar_position: 20
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->

## Scalar Utility Functions

This page gathers general-purpose functions that don't belong to one data type. The table-function examples read the tables created in [Setup](#setup).

| Name                                                                                                 | Description                                                                                                                                                                                                                                                                                                                                                                         |
| :--------------------------------------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`alias(column)`](#aliascolumn)                                                                      | The name of the column. |
| [`can_cast_implicitly(source_value, target_value)`](#can_cast_implicitlysource_value-target_value)   | Whether the type of `source_value` casts to the type of `target_value` without an explicit cast. |
| [`coalesce(expr, ...)`](#coalesceexpr-)                                                              | The first argument that isn't `NULL`. Takes one or more arguments of any kind of expression. |
| [`constant_or_null(arg1, arg2)`](#constant_or_nullarg1-arg2)                                         | `NULL` when `arg2` is `NULL`, and `arg1` otherwise. |
| [`count_if(x)`](#count_ifx)                                                                          | Aggregate function; counts the rows for which the `BOOLEAN` argument `x` is `true`.                                                                                                                                                                                                                                                                                                  |
| [`create_sort_key(parameters...)`](#create_sort_keyparameters)                                       | A `BLOB` whose byte order follows the sort order that the values and their sort modifiers give. |
| [`current_catalog()`](#current_catalog)                                                              | The name of the catalog in use. The default is `postgres`. |
| [`current_database()`](#current_database)                                                            | The name of the database in use. |
| [`current_query()`](#current_query)                                                                  | The text of the running query. |
| [`current_schema()`](#current_schema)                                                                | The name of the schema in use. The default is `public`. |
| [`current_schemas(boolean)`](#current_schemasboolean)                                                | The list of schemas on the search path. With `true`, it also lists the implicit ones. |
| [`current_setting('setting_name')`](#current_settingsetting_name)                                    | The value of a configuration setting. |
| [`currval('sequence_name')`](#currvalsequence_name)                                                  | The value `nextval` last returned for the sequence in this session. `nextval` must run before it. |
| [`error(message)`](#errormessage)                                                                    | Fails the query with `message` as the error. |
| [`equi_width_bins(min, max, bincount, nice := false)`](#equi_width_binsmin-max-bincount-nice--false) | The upper bounds of `bincount` bins of equal width between `min` and `max`, to pass to functions such as [`histogram`](aggregates.md#histogramarg-boundaries). With `nice = true`, the bounds and the bin count can shift to rounder numbers. |
| [`format_type(type_oid, typemod)`](#format_typetype_oid-typemod)                                     | Returns the SQL name of the type with the given oid and type modifier, such as `numeric(10,2)`.                                                                                                                                                                                                                                                                                     |
| [`gen_random_uuid()`](#gen_random_uuid)                                                              | A random UUID, such as `eeccb8c5-9943-b2bb-bb5e-222f4e14b687`. |
| [`getenv(var)`](#getenvvar)                                                                          | The value of the environment variable `var`, in the command line client (`serenedb shell`) only. |
| [`hash(value)`](#hashvalue)                                                                          | A `UBIGINT` hash of `value`. The hash function can differ between SereneDB versions. |
| [`hash_city64(value, ...)`](#hash_city64value-)                                                      | Returns a `UBIGINT` with the CityHash64 hash of the values. It is the same in every SereneDB version.                                                                                                                                                                                                                                                                               |
| [`icu_sort_key(string, collator)`](#icu_sort_keystring-collator)                                     | A [sort key](https://unicode-org.github.io/icu/userguide/collation/architecture.html#sort-keys) that orders strings, special characters included, by the rules of a locale. `collator` is optional. |
| [`if(a, b, c)`](#ifa-b-c)                                                                            | `b` when `a` is true, `c` otherwise. |
| [`ifnull(expr, other)`](#ifnullexpr-other)                                                           | `coalesce` with exactly two arguments. |
| [`is_histogram_other_bin(arg)`](#is_histogram_other_binarg)                                          | `true` when `arg` is the value of its type that collects everything else: the last bin of [`histogram_exact`](aggregates.md#histogram_exactarg-elements), and the upper bound of the last bin of [`histogram`](aggregates.md#histogramarg-boundaries). |
| [`lastval()`](#lastval)                                                                              | Return the value `nextval` most recently returned in the current session, for whichever sequence it advanced.                                                                                                                                                                                                                                                                      |
| [`md5(string)`](#md5string)                                                                          | Returns the MD5 hash of the `string` as a `VARCHAR`.                                                                                                                                                                                                                                                                                                                                |
| [`md5_number(string)`](#md5_numberstring)                                                            | Returns the MD5 hash of the `string` as a `UHUGEINT`.                                                                                                                                                                                                                                                                                                                               |
| [`md5_number_lower(string)`](#md5_number_lowerstring)                                                | The lower 8 bytes of the MD5 hash of `string`, as a `UBIGINT`. |
| [`md5_number_upper(string)`](#md5_number_upperstring)                                                | The upper 8 bytes of the MD5 hash of `string`, as a `UBIGINT`. |
| [`nextval('sequence_name')`](#nextvalsequence_name)                                                  | Advances the sequence and returns its new value. |
| [`nullif(a, b)`](#nullifa-b)                                                                         | Return `NULL` if `a = b`, else return `a`, in the type `a` and `b` are compared in.                                                                                                                                                                                                                                                                                                 |
| [`num_nonnulls(value, ...)`](#num_nonnullsvalue-)                                                    | Returns the number of arguments that are not `NULL`.                                                                                                                                                                                                                                                                                                                                |
| [`num_nulls(value, ...)`](#num_nullsvalue-)                                                          | Returns the number of arguments that are `NULL`.                                                                                                                                                                                                                                                                                                                                    |
| [`parse_formatted_bytes(string)`](#parse_formatted_bytesstring)                                      | The number of bytes, as a `UBIGINT`, that a size such as `'16 KiB'` stands for. Text that isn't a size is an error. |
| [`pg_backend_pid()`](#pg_backend_pid)                                                                | Returns the ID of the current session, as `pg_stat_activity` shows it.                                                                                                                                                                                                                                                                                                              |
| [`pg_cancel_backend(pid)`](#pg_cancel_backendpid)                                                    | Cancels the statement that the session with the ID `pid` is running.                                                                                                                                                                                                                                                                                                                |
| [`pg_database_size(database)`](#pg_database_sizedatabase)                                            | Returns the size of a database in bytes.                                                                                                                                                                                                                                                                                                                                            |
| [`pg_relation_size(relation)`](#pg_relation_sizerelation)                                            | Returns the size of a table in bytes. `pg_table_size` and `pg_total_relation_size` return the same.                                                                                                                                                                                                                                                                                 |
| [`pg_size_pretty(size)`](#pg_size_prettysize)                                                        | A number of bytes as a text with a unit, such as `10 kB` or `10 MB`. |
| [`pg_typeof(expression)`](#pg_typeofexpression)                                                      | The type of the expression's result, in lower case, as PostgreSQL names it. |
| [`query(`_`query_string`_`)`](#queryquery_string)                                                    | Table function that runs the query in _`query_string`_ and returns its rows. |
| [`query_table(`_`tbl_name`_`)`](#query_tabletbl_name)                                                | Table function that returns the rows of the table named _`tbl_name`_. |
| [`query_table(`_`tbl_names`_`, [`_`by_name`_`])`](#query_tabletbl_names-by_name)                     | Table function that returns the rows of all tables in the list _`tbl_names`_, one table after another. With _`by_name`_ set to `true`, it matches their columns as [`UNION ALL BY NAME`](../select/set-operations.md#union-all-by-name) does. |
| [`set_config(setting_name, new_value, is_local)`](#set_configsetting_name-new_value-is_local)        | Set the configuration setting and return its new value; with `is_local` `true`, until the end of the transaction. |
| [`sha1(string)`](#sha1string)                                                                        | Returns a `VARCHAR` with the SHA-1 hash of the `string`.                                                                                                                                                                                                                                                                                                                            |
| [`sha256(string)`](#sha256string)                                                                    | Returns a `VARCHAR` with the SHA-256 hash of the `string`.                                                                                                                                                                                                                                                                                                                          |
| [`sleep_ms(milliseconds)`](#sleep_msmilliseconds)                                                    | Waits for `milliseconds` and returns `NULL`. |
| [`stats(expression)`](#statsexpression)                                                              | The statistics of `expression`, such as its range and its number of `NULL`s. `expression` can be a column, a constant or any other expression. |
| [`switch(value, cases[, default])`](#switchvalue-cases-default)                                      | Returns the value that the map `cases` holds for the key `value`, and `default` if it has no such key.                                                                                                                                                                                                                                                                              |
| [`to_regtype(type_name)`](#to_regtypetype_name)                                                      | Returns the type with the given name, or `NULL` if there is none.                                                                                                                                                                                                                                                                                                                   |
| [`txid_current()`](#txid_current)                                                                    | The identifier of the current transaction, as a `UBIGINT`. A transaction without one gets one. |
| [`typeof(expression)`](#typeofexpression)                                                            | The name of the type of the expression's result. |
| [`uuid()`](#uuid)                                                                                    | A random version 4 UUID, such as `eeccb8c5-9943-b2bb-bb5e-222f4e14b687`. |
| [`uuidv4()`](#uuidv4)                                                                                | A random version 4 UUID, such as `eeccb8c5-9943-b2bb-bb5e-222f4e14b687`. |
| [`uuidv7([shift])`](#uuidv7shift)                                                                    | A version 7 UUID, which starts with the time it was made, or that time plus `shift`, such as `81964ebe-00b1-7e1d-b0f9-43c29b6fb8f5`. |
| [`uuid_extract_timestamp(uuid)`](#uuid_extract_timestampuuid)                                        | The time stored in a UUID of version 1 or 7, as `TIMESTAMP WITH TIME ZONE`. |
| [`uuid_extract_version(uuid)`](#uuid_extract_versionuuid)                                            | The version of a UUID, such as `4` or `7`. |
| [`version()`](#version)                                                                              | The SereneDB version of the server. |

### Setup {#setup}

<SqlLogicTest id="reference/sql/functions/utility/setup" />

#### `alias(column)`

Returns the name of the column.

<SqlLogicTest id="reference/sql/functions/utility/alias" />

#### `can_cast_implicitly(source_value, target_value)`

Returns whether a value of the type of `source_value` would be cast to the type of `target_value` without an explicit cast.

<SqlLogicTest id="reference/sql/functions/utility/can_cast_implicitly" />

<a id="checkpointdatabase"></a>
<a id="force_checkpointdatabase"></a>

The [`CHECKPOINT`](../statements/checkpoint.md) statement writes a snapshot of every database of the server at once.

#### `coalesce(expr, ...)`

Returns the first argument whose value isn't `NULL`, or `NULL` when all are. It takes one or more arguments, and each can be any expression: a column, a literal, a function call and so on.

<SqlLogicTest id="reference/sql/functions/utility/coalesce" />

[NULL values](../types/nulls.md#coalesce) has more examples.

#### `constant_or_null(arg1, arg2)`

Returns `NULL` when `arg2` is `NULL`, and `arg1` otherwise.

<SqlLogicTest id="reference/sql/functions/utility/constant_or_null" />

#### `count_if(x)`

Aggregate function; counts the rows for which the `BOOLEAN` argument `x` is `true`.

<SqlLogicTest id="reference/sql/functions/utility/count_if" />

#### `create_sort_key(parameters...)`

Returns a `BLOB` built from one or more values, each followed by its sort modifier, such as `'ASC NULLS FIRST'` or `'DESC NULLS LAST'`. Comparing two such keys byte by byte gives the order that sorting by those values would give. A modifier must end with `NULLS FIRST` or `NULLS LAST`.

<SqlLogicTest id="reference/sql/functions/utility/create_sort_key" />

#### `current_catalog()`

Returns the name of the catalog in use. The default is `postgres`.

<SqlLogicTest id="reference/sql/functions/utility/current_catalog" />

#### `current_database()`

Returns the name of the database in use.

<SqlLogicTest id="reference/sql/functions/utility/current_database" />

#### `current_query()`

Returns the text of the query that calls it. In an option of a `COPY` to or from the client, the text is empty.

<SqlLogicTest id="reference/sql/functions/utility/current_query" />

#### `current_schema()`

Returns the name of the schema in use. The default is `public`. With an empty `search_path` no schema is in use, and the result is `NULL`.

<SqlLogicTest id="reference/sql/functions/utility/current_schema" />

#### `current_schemas(boolean)`

Returns the schemas of the search path as a list. With `true`, the list also holds the schemas searched implicitly, such as `pg_catalog`.

<SqlLogicTest id="reference/sql/functions/utility/current_schemas" />

#### `current_setting('setting_name')`

Returns the value that a configuration setting has in this session.

<SqlLogicTest id="reference/sql/functions/utility/current_setting" />

The setting can also be a [custom parameter](../statements/set.md#custom-parameters) such as `app.tenant`. `current_setting('setting_name', true)` returns `NULL` instead of failing when no such setting exists.

#### `currval('sequence_name')`

Returns the value that `nextval` last returned for this sequence in this session. Before the first `nextval` call on the sequence in the session, it fails with `currval: sequence is not yet defined in this session`.

<SqlLogicTest id="reference/sql/functions/utility/currval" />

#### `error(message)`

Fails the query with the error `message`.

<SqlLogicTest id="reference/sql/functions/utility/error" />

#### `equi_width_bins(min, max, bincount, nice := false)`

Splits the range from `min` to `max` into `bincount` bins of equal width and returns the upper bound of each, for functions such as [`histogram`](aggregates.md#histogramarg-boundaries). With `nice = true`, `min`, `max` and `bincount` can change so that the bounds are round numbers that are easier to read.

<SqlLogicTest id="reference/sql/functions/utility/equi_width_bins" />

#### `format_type(type_oid, typemod)`

Returns the SQL name of the type with the oid `type_oid` and the type modifier `typemod`: `format_type(1700, 655366)` returns `numeric(10,2)`. With `NULL` as the modifier it returns the name alone. For the columns of a table, the two values are `atttypid` and `atttypmod` in `pg_attribute`.

#### `gen_random_uuid()`

Returns a random version 4 UUID, such as `eeccb8c5-9943-b2bb-bb5e-222f4e14b687`.

<SqlLogicTest id="reference/sql/functions/utility/gen_random_uuid" />

#### `getenv(var)`

Returns the value of the environment variable `var`. It exists only in the command line client ([`serenedb shell`](../../cli/serenedb-shell.md)); over a server connection the function doesn't exist.

<SqlLogicTest id="reference/sql/functions/utility/getenv" />

#### `hash(value)`

Returns a `UBIGINT` hash of `value`, or of several values together: `hash(a, b)`. A value has the same hash in every session and on every server, x86-64 or ARM, of one SereneDB version; a later version can return a different hash for it. Equal numbers of different types can have different hashes, so cast them to one type before comparing their hashes. The hash is not a cryptographic one.

<SqlLogicTest id="reference/sql/functions/utility/hash" />

#### `hash_city64(value, ...)`

Returns a `UBIGINT` with the [CityHash64](https://github.com/google/cityhash) hash (CityHash v1.1) of the bytes of `value`: the UTF-8 bytes of a `VARCHAR`, the bytes of a `BLOB`, and for a `BOOLEAN`, an integer or a floating-point number its little-endian bytes at the width of its type, so `hash_city64(1)` (an `INTEGER`) and `hash_city64(1::BIGINT)` differ. Each further value is hashed with `CityHash64WithSeed`, seeded with the hash of the values before it. The result is the same in every SereneDB version and matches other CityHash v1.1 implementations. It is `NULL` if any argument is `NULL`. Other types must be cast to one of these first, `DECIMAL` included: `hash_city64(1.5)` fails, and `hash_city64(1.5::DOUBLE)` works.

<SqlLogicTest id="reference/sql/functions/utility/hash_city64" />

#### `icu_sort_key(string, collator)`

Returns a [sort key](https://unicode-org.github.io/icu/userguide/collation/architecture.html#sort-keys) for `string`. Sorting by the keys orders the strings, special characters included, by the rules of the locale `collator`. The `collator` argument is optional.

<SqlLogicTest id="reference/sql/functions/utility/icu_sort_key" />

#### `if(a, b, c)`

Returns `b` when `a` is true, and `c` when `a` is false or `NULL`. It gives the same result as `CASE WHEN a THEN b ELSE c END`.

<SqlLogicTest id="reference/sql/functions/utility/if" />

#### `ifnull(expr, other)`

Returns `expr`, or `other` when `expr` is `NULL`: `coalesce` with two arguments.

<SqlLogicTest id="reference/sql/functions/utility/ifnull" />

#### `is_histogram_other_bin(arg)`

Returns `true` when `arg` is the value that its type uses for "everything else": the catch-all bin of [`histogram_exact`](aggregates.md#histogram_exactarg-elements), which is also the upper bound of the last bin of [`histogram`](aggregates.md#histogramarg-boundaries). For `VARCHAR`, that value is the empty string.

<SqlLogicTest id="reference/sql/functions/utility/is_histogram_other_bin" />

#### `lastval()`

Return the value `nextval` most recently returned in the current session, for whichever sequence it advanced. It fails until `nextval` has run in the session, after that sequence is dropped, and without `USAGE` or `SELECT` on that sequence.

<SqlLogicTest id="reference/sql/functions/utility/lastval" />

#### `md5(string)`

Returns the MD5 hash of the `string` as a `VARCHAR`.

<SqlLogicTest id="reference/sql/functions/utility/md5" />

#### `md5_number(string)`

Returns the MD5 hash of the `string` as a `UHUGEINT`.

<SqlLogicTest id="reference/sql/functions/utility/md5_number" />

#### `md5_number_lower(string)`

Returns the lower 8 bytes of the MD5 hash of `string` as a `UBIGINT`.

<SqlLogicTest id="reference/sql/functions/utility/md5_number_lower" />

#### `md5_number_upper(string)`

Returns the upper 8 bytes of the MD5 hash of `string` as a `UBIGINT`.

<SqlLogicTest id="reference/sql/functions/utility/md5_number_upper" />

#### `nextval('sequence_name')`

Advances the sequence and returns its new value. `sequence_name` is read as the name is in SQL text, optionally schema-qualified: an unquoted part folds as an unquoted identifier does, a part in double quotes is kept as written. `currval` and `setval` read the name the same way.

<SqlLogicTest id="reference/sql/functions/utility/nextval" />

#### `nullif(a, b)`

Return `NULL` if `a = b`, else return `a`. The result has the type `a` and `b` are compared in, so `nullif(5, 5.5)` is a `NUMERIC`. Each argument is evaluated once.

<SqlLogicTest id="reference/sql/functions/utility/nullif" />

#### `num_nonnulls(value, ...)`

Returns the number of arguments that are not `NULL`: `num_nonnulls(1, NULL, 'a')` returns `2`.

#### `num_nulls(value, ...)`

Returns the number of arguments that are `NULL`: `num_nulls(1, NULL, 'a')` returns `1`.

#### `parse_formatted_bytes(string)`

Returns the number of bytes, as a `UBIGINT`, that a size written for people stands for, such as `'16 KiB'`. Text that isn't such a size is an error.

<SqlLogicTest id="reference/sql/functions/utility/parse_formatted_bytes" />

#### `pg_backend_pid()`

Returns the ID of the current session, which `pg_stat_activity` shows in its `pid` column.

#### `pg_cancel_backend(pid)`

Cancels the statement that the session with the ID `pid` is running. The session stays connected; `pg_terminate_backend(pid)` closes it. Both return `true`, or `false` with a warning if there is no such session. A role can call them on its own sessions; [privileges](../../../operate/security/privileges.md#predefined-roles) describes who may call them on the sessions of other roles.

#### `pg_database_size(database)`

Returns the size of the tables and indexes of a database in bytes. The argument is the name or the oid of the database.

#### `pg_relation_size(relation)`

Returns the size in bytes of a table with its indexes, or of an inverted index on a view. For a table, `pg_table_size(relation)` and `pg_total_relation_size(relation)` return the same. For a view, `pg_total_relation_size(relation)` returns the size of its inverted indexes. An index on a table has no storage of its own, so its size is `0`. [`pg_size_pretty`](#pg_size_prettysize) adds a unit: `pg_size_pretty(pg_relation_size('events'))` returns a text such as `10 MB`.

#### `pg_size_pretty(size)`

Converts `size`, a number of bytes given as a `BIGINT` or a `NUMERIC`, to a text with a unit: `bytes`, `kB`, `MB`, `GB`, `TB` or `PB`, each 1024 times the one before. The unit is the largest one that leaves at least 10 of it, and the number is rounded half away from zero; below 10240 the text is `size` itself followed by `bytes`. Negative sizes keep their sign.

<SqlLogicTest id="reference/sql/functions/utility/pg_size_pretty" />

#### `pg_typeof(expression)`

Returns the name of the type of the expression's result in lower case, as PostgreSQL names it.

<SqlLogicTest id="reference/sql/functions/utility/pg_typeof" />

#### `query(query_string)`

Table function that runs the query in `query_string` and returns its rows. `query_string` must hold one statement that returns rows, such as a `SELECT` or `VALUES` query. `PIVOT` and `UNPIVOT` work too, and so do `DESCRIBE`, `SUMMARIZE` and `SHOW`. A `PIVOT` needs an explicit `IN` list. Any other statement, or more than one, fails with `Expected a single SELECT statement`. A function inside the statement can still change the database or the session, such as `nextval` or `set_config`. See [Dynamic SQL with query and query_table](#dynamic-sql-with-query-and-query_table) for what the argument can be.

<SqlLogicTest id="reference/sql/functions/utility/query" />

#### `query_table(tbl_name)`

Table function that returns the rows of the table named `tbl_name`.

<SqlLogicTest id="reference/sql/functions/utility/query_table" />

#### `query_table(tbl_names, [by_name])`

Table function that returns the rows of every table in the list `tbl_names`. By default it matches the columns by their position. With `by_name` set to `true`, it matches them by name, as [`UNION ALL BY NAME`](../select/set-operations.md#union-all-by-name) does.

<SqlLogicTest id="reference/sql/functions/utility/query_table_union" />

#### `set_config(setting_name, new_value, is_local)`

Sets the configuration setting `setting_name` to `new_value` and returns the new value, as `SET` does, or as `SET LOCAL` does when `is_local` is `true`. A query that calls `set_config` runs on one thread, because the rest of the query reads the settings it changes.

#### `sha1(string)`

Returns a `VARCHAR` with the SHA-1 hash of the `string`.

<SqlLogicTest id="reference/sql/functions/utility/sha1" />

#### `sha256(string)`

Returns a `VARCHAR` with the SHA-256 hash of the `string`.

<SqlLogicTest id="reference/sql/functions/utility/sha256" />

#### `sleep_ms(milliseconds)`

Waits for `milliseconds` before it returns `NULL`.

<SqlLogicTest id="reference/sql/functions/utility/sleep_ms" />

#### `stats(expression)`

Returns the statistics of `expression` where they are known: its smallest and largest value (`min`, `max`), how many `NULL`s (`null_count`) and other values (`value_count`) it has, and for integers and decimals their `sum`. A count of `0` means that there are none, and `NULL` that their number is unknown, as behind a filter or a join and for anything but a plain column. A `LIMIT` is not taken into account. `expression` can be a column, a constant or any other expression.

<SqlLogicTest id="reference/sql/functions/utility/stats" />

#### `switch(value, cases[, default])`

Returns the value that the map `cases` holds for the key `value`: `switch(2, MAP {1: 'one', 2: 'two'})` returns `two`. If the map has no such key, the result is `default`, or `NULL` without a default. `cases` must be a constant map; use [`CASE`](../expressions/conditional.md) when a key or a result comes from a column.

#### `to_regtype(type_name)`

Returns the type with the given name as a `regtype`, or `NULL` if there is none. For example, `to_regtype('int4')` returns `integer`.

A type on a foreign server has no local OID. For such a type, `to_regtype` returns `NULL` and a cast to `regtype` reports that the type is on a server and has no OID.

#### `txid_current()`

Returns the identifier of the current transaction as a `UBIGINT`. A transaction that has no identifier yet gets one.

<SqlLogicTest id="reference/sql/functions/utility/txid_current" />

#### `typeof(expression)`

Returns the name of the type of the expression's result.

<SqlLogicTest id="reference/sql/functions/utility/typeof" />

#### `uuid()`

Returns a random version 4 UUID, such as `eeccb8c5-9943-b2bb-bb5e-222f4e14b687`.

<SqlLogicTest id="reference/sql/functions/utility/uuid" />

#### `uuidv4()`

Returns a random version 4 UUID, such as `eeccb8c5-9943-b2bb-bb5e-222f4e14b687`.

<SqlLogicTest id="reference/sql/functions/utility/uuidv4" />

<a id="uuidv7"></a>

#### `uuidv7([shift])` {#uuidv7shift}

Returns a version 7 UUID, such as `81964ebe-00b1-7e1d-b0f9-43c29b6fb8f5`. It begins with the time it was made, and the rest is random. With `shift`, an `INTERVAL`, it begins with that time plus `shift`: `uuidv7(INTERVAL '-1 day')`.

<SqlLogicTest id="reference/sql/functions/utility/uuidv7" />

<a id="uuid_extract_timestampuuidv7"></a>

#### `uuid_extract_timestamp(uuid)`

Returns the time stored in a UUID of version 1 or 7 as a `TIMESTAMP WITH TIME ZONE`. The result is `NULL` for the other versions, which store no time.

<SqlLogicTest id="reference/sql/functions/utility/uuid_extract_timestamp" />

#### `uuid_extract_version(uuid)`

Returns the version of a UUID, such as `4` or `7`, and `NULL` if the UUID doesn't have the standard layout, such as the one that has only zeros.

<SqlLogicTest id="reference/sql/functions/utility/uuid_extract_version" />

#### `version()`

Returns the version of the server, with the PostgreSQL version it reports and the SereneDB version.

<SqlLogicTest id="reference/sql/functions/utility/version" />

## Utility Table Functions

A [table function](../select/joins.md#table-functions) stands in place of a table in a `FROM` clause.

| Name                                                           | Description                                                                                                                                                                                                         |
| :------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`glob(search_path)`](#globsearch_path)                        | The names of the files that _search_path_ matches, in one column named `file`. _search_path_ can use [glob patterns](./pattern-matching.md). |
| [`read_blob(source)`](#read_blobsource)                        | Returns a row for each file of `source` (a filename, a list of filenames, or a glob pattern), with its content as a `BLOB`.                                                                                         |
| [`read_text(source)`](#read_textsource)                        | Returns a row for each file of `source` (a filename, a list of filenames, or a glob pattern), with its content as a `VARCHAR`.                                                                                      |
| [`repeat_row(varargs, num_rows)`](#repeat_rowvarargs-num_rows) | `num_rows` rows that each hold the values of `varargs`. |

#### `glob(search_path)`

Returns the names of the files that _search_path_ matches, in one column named `file`. _search_path_ can use [glob patterns](./pattern-matching.md).

<SqlLogicTest id="reference/sql/functions/utility/glob" />

#### `read_blob(source)`

Returns a row for each file of `source` (a filename, a list of filenames, or a glob pattern), with its content as a `BLOB` in the column `content`. The other columns are `filename`, `size` and `last_modified`. See the [`read_blob` guide](../../../data/index.md#read_blob) for more details.

<SqlLogicTest id="reference/sql/functions/utility/read_blob" />

#### `read_text(source)`

Returns a row for each file of `source` (a filename, a list of filenames, or a glob pattern), with its content as a `VARCHAR` in the column `content`. The other columns are `filename`, `size` and `last_modified`. A file whose content isn't valid UTF-8 makes it fail, with an error that suggests `read_blob`. See the [`read_text` guide](../../../data/index.md#read_text) for more details.

<SqlLogicTest id="reference/sql/functions/utility/read_text" />

#### `repeat_row(varargs, num_rows)`

Returns `num_rows` rows, each holding the values given in `varargs`.

<SqlLogicTest id="reference/sql/functions/utility/repeat_row" />

## Dynamic SQL with query and query_table

[`query_table`](#query_tabletbl_name) reads a table whose name is a string, and [`query`](#queryquery_string) runs a query written in a string. Both let a query decide at run time which table it reads or which SQL it runs.

The argument must be known before the query starts, such as a literal or a parameter of a prepared statement or a macro. An expression built from such values works too. A column of another table in the same `FROM` clause fails with `does not support lateral join column parameters`.

A prepared statement can take the table name as a parameter:

<SqlLogicTest id="reference/sql/functions/utility/query_table_prepared" />

A table's name that a macro or a function takes as an argument and hands to `query_table` belongs to the caller: it finds the caller's tables, temporary ones included, also when the macro is in another database or has a `search_path` of its own. The default of a parameter, and a name that the body builds, are looked up like the other names in strings of the body.

With the [`COLUMNS` expression](../expressions/star.md#columns-expression), `query_table` makes table macros that work on any table. This one returns the largest value of every column:

<SqlLogicTest id="reference/sql/functions/utility/query_table_macro" />

A macro can also return one row for each column, with `alias(COLUMNS(*))` and `unnest`. This one gives the smallest and largest value of every column, a short form of [`SUMMARIZE`](../statements/summarize.md):

<SqlLogicTest id="reference/sql/functions/utility/query_table_summary" />

`query` takes a whole statement, so a macro can build the SQL from its parameters. This one returns the `n` rows with the largest values in a column:

<SqlLogicTest id="reference/sql/functions/utility/query_macro" />

The statement can also be an `UNPIVOT`. This macro turns columns into rows in the style of pandas' `stack`: it keeps the columns listed in `keep` and unpivots all the others:

<SqlLogicTest id="reference/sql/functions/utility/query_unpivot_macro" />
