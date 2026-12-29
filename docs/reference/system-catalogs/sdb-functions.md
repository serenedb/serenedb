---
title: Metadata Functions
sidebar_label: Metadata Functions
description: "Query database metadata with `sdb_` table functions such as sdb_tables(), sdb_columns() and sdb_settings(). Each function's output columns are listed."
redirect_from:
    - /docs/sql/functions/metadata
    - /docs/sql/meta/duckdb_table_functions
    - /docs/sql/functions/duckdb_table_functions
split: headings
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB offers a collection of table functions that provide metadata about the current database. These functions reside in the `pg_catalog` schema and their names are prefixed with `sdb_`.

Only a superuser may call the functions that list catalog objects, such as `sdb_tables()`, `sdb_columns()` and `sdb_schemas()`. Other roles find the objects they may see in `pg_catalog` and [`information_schema`](./information-schema.md). [Superuser-only operations](../../operate/security/privileges.md#superuser-only-operations) lists the other functions only a superuser may call.

The resultset returned by an `sdb_` table function may be used just like an ordinary table or view. For example, you can use an `sdb_` function call in the `FROM` clause of a `SELECT` statement, and you may refer to the columns of its returned resultset elsewhere in the statement, for example in the `WHERE` clause.

Table functions are still functions, and you should write parentheses after the function name to call it to obtain its returned resultset:

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_001" />


Alternatively, you may execute table functions also using the [`CALL`](../sql/statements/call.md) syntax:

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_002" />


In this case too, the parentheses are mandatory.

<DocCallout type="tip">

For some of the `sdb_%` functions, there is also an identically named view available, which also resides in the `pg_catalog` schema. Typically, these views do a `SELECT` on the `sdb_` table function with the same name, while filtering out those objects that are marked as internal. We mention it here, because if you accidentally omit the parentheses in your `sdb_` table function call, you might still get a result, but from the identically named view.

</DocCallout>

Example:

The `sdb_views()` _table function_ returns all views, including those marked internal:

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_003" />


The `sdb_views` _view_ returns views that are not marked as internal:

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_004" />

The functions list the objects of every database of this server, and the temporary objects of the session with `pg_temp` as their database and schema. The objects of an [attached](../sql/statements/attach.md) PostgreSQL, ClickHouse or Iceberg catalog, and of a server made with [`CREATE SERVER`](../sql/statements/create-server.md), are listed when a filter names it, such as `WHERE database_name = 'my_postgres'`, or after `USE my_postgres`. A filter on `database_name`, such as `WHERE database_name = current_database()`, also makes a listing read only the databases it names.

A listing leaves out what it cannot read, at the smallest part it can: a catalog whose server is unreachable, a schema whose objects cannot be listed, or an object whose details cannot be read. It warns about each part that it leaves out, and everything else is still listed.


The following metadata functions are available:

| Function | Description |
| :------- | :---------- |
| [`sdb_available_metrics()`](#sdb_available_metrics) | Metrics the query profiler can collect |
| [`sdb_columns()`](#sdb_columns) | Columns of all tables and views |
| [`sdb_constraints()`](#sdb_constraints) | Constraints defined on tables |
| [`sdb_coordinate_systems()`](#sdb_coordinate_systems) | Available coordinate reference systems (CRS) |
| [`sdb_databases()`](#sdb_databases) | Databases, servers and attached catalogs |
| [`sdb_dependencies()`](#sdb_dependencies) | Which objects depend on which |
| [`sdb_external_file_cache()`](#sdb_external_file_cache) | Cached blocks of external files |
| [`sdb_functions()`](#sdb_functions) | Functions and macros |
| [`sdb_indexes()`](#sdb_indexes) | Secondary indexes |
| [`sdb_job_runs()`](#sdb_job_runs) | Most recent runs of scheduled jobs |
| [`sdb_jobs()`](#sdb_jobs) | Scheduled jobs and their run state |
| [`sdb_keywords()`](#sdb_keywords) | Keywords and reserved words |
| [`sdb_log_contexts()`](#sdb_log_contexts) | Contexts of log entries |
| [`sdb_logs()`](#sdb_logs) | Log entries |
| [`sdb_memory()`](#sdb_memory) | Buffer manager memory usage |
| [`sdb_optimizers()`](#sdb_optimizers) | Available optimization rules |
| [`sdb_prepared_statements()`](#sdb_prepared_statements) | Prepared statements in the current connection |
| [`sdb_profiling_settings()`](#sdb_profiling_settings) | Current profiling-related settings |
| [`sdb_reindex_runs()`](#sdb_reindex_runs) | Most recent passes over indexes on views |
| [`sdb_schemas()`](#sdb_schemas) | Schemas |
| [`sdb_secret_type_parameters()`](#sdb_secret_type_parameters) | Parameters of each secret type |
| [`sdb_secret_types()`](#sdb_secret_types) | Supported secret types |
| [`sdb_secrets()`](#sdb_secrets) | Defined secrets (sensitive fields redacted) |
| [`sdb_sequences()`](#sdb_sequences) | Sequences |
| [`sdb_settings()`](#sdb_settings) | Configuration settings |
| [`sdb_stack_trace()`](#sdb_stack_trace) | Call stack of every server thread |
| [`sdb_subscription_errors()`](#sdb_subscription_errors) | Last error of each subscription |
| [`sdb_tables()`](#sdb_tables) | Base tables |
| [`sdb_temporary_files()`](#sdb_temporary_files) | Temporary files written to disk |
| [`sdb_triggers()`](#sdb_triggers) | Triggers defined on tables |
| [`sdb_types()`](#sdb_types) | Data types |
| [`sdb_variables()`](#sdb_variables) | Variables |
| [`sdb_views()`](#sdb_views) | Views |


## `sdb_available_metrics`

The `sdb_available_metrics()` function lists the metrics the [query profiler](../../analytics/performance/query-plans.md) can collect. The [`tracked_metrics`](../settings.md#logging-metrics-and-profiling) setting selects the ones it collects.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_033" />

| Column        | Description                                                                          | Type      |
| :------------ | :----------------------------------------------------------------------------------- | :-------- |
| `metric_name` | The name of the metric.                                                              | `VARCHAR` |
| `metric_type` | The type of the metric's value: `uint64`, `double`, `string` or `map`.               | `VARCHAR` |
| `description` | A description of the metric.                                                         | `VARCHAR` |
| `unit`        | The unit of the value, e.g., `seconds`. An empty string for a metric without a unit. | `VARCHAR` |

## `sdb_columns`

The `sdb_columns()` function provides metadata about the columns available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_005" />

| Column                     | Description                                                                                                                                                                                                                                                                                      | Type      |
| :------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :-------- |
| `database_name`            | The name of the database that contains the column object.                                                                                                                                                                                                                                        | `VARCHAR` |
| `database_oid`             | Internal identifier of the database that contains the column object.                                                                                                                                                                                                                             | `BIGINT`  |
| `schema_name`              | The SQL name of the schema that contains the table object that defines this column.                                                                                                                                                                                                              | `VARCHAR` |
| `schema_oid`               | Internal identifier of the schema object that contains the table of the column.                                                                                                                                                                                                                  | `BIGINT`  |
| `table_name`               | The SQL name of the table that defines the column.                                                                                                                                                                                                                                               | `VARCHAR` |
| `table_oid`                | Internal identifier (name) of the table object that defines the column.                                                                                                                                                                                                                          | `BIGINT`  |
| `column_name`              | The SQL name of the column.                                                                                                                                                                                                                                                                      | `VARCHAR` |
| `column_index`             | The unique position of the column within its table.                                                                                                                                                                                                                                              | `INTEGER` |
| `comment`                  | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                                                                                                                                                                                                                 | `VARCHAR` |
| `internal`                 | `true` if this column is built-in, `false` if it is user-defined.                                                                                                                                                                                                                                | `BOOLEAN` |
| `column_default`           | The default value of the column (expressed in SQL)                                                                                                                                                                                                                                               | `VARCHAR` |
| `is_nullable`              | `true` if the column can hold `NULL` values; `false` if the column cannot hold `NULL`-values.                                                                                                                                                                                                    | `BOOLEAN` |
| `data_type`                | The name of the column data type.                                                                                                                                                                                                                                                                | `VARCHAR` |
| `data_type_id`             | The internal identifier of the column data type.                                                                                                                                                                                                                                                 | `BIGINT`  |
| `character_maximum_length` | Always `NULL`. SereneDB [text types](../sql/types/text.md) do not enforce a value length restriction based on a length type parameter.                                                                                                                                                   | `INTEGER` |
| `numeric_precision`        | The number of units (in the base indicated by `numeric_precision_radix`) used for storing column values. For integral and approximate numeric types, this is the number of bits. For decimal types, this is the number of digit positions.                                                       | `INTEGER` |
| `numeric_precision_radix`  | The number-base of the units in the `numeric_precision` column. For integral and approximate numeric types, this is `2`, indicating the precision is expressed as a number of bits. For the `decimal` type this is `10`, indicating the precision is expressed as a number of decimal positions. | `INTEGER` |
| `numeric_scale`            | Applicable to `decimal` type. Indicates the maximum number of fractional digits (i.e., the number of digits that may appear after the decimal separator).                                                                                                                                        | `INTEGER` |
| `is_generated`             | `true` for a [generated column](../sql/statements/create-table.md#generated-columns).                                                                                                                                                                                                   | `BOOLEAN` |
| `generation_expression`    | The expression that computes a generated column, `NULL` for other columns.                                                                                                                                                                                                                       | `VARCHAR` |

The [`information_schema.columns`](./information-schema.md#columns-columns) system view provides a more standardized way to obtain metadata about database columns, but the `sdb_columns` function also returns metadata about SereneDB internal objects.

## `sdb_constraints`

The `sdb_constraints()` function provides metadata about the constraints available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_006" />

| Column                      | Description                                                                                                                    | Type        |
| :-------------------------- | :----------------------------------------------------------------------------------------------------------------------------- | :---------- |
| `database_name`             | The name of the database that contains the constraint.                                                                         | `VARCHAR`   |
| `database_oid`              | Internal identifier of the database that contains the constraint.                                                              | `BIGINT`    |
| `schema_name`               | The SQL name of the schema that contains the table on which the constraint is defined.                                         | `VARCHAR`   |
| `schema_oid`                | Internal identifier of the schema object that contains the table on which the constraint is defined.                           | `BIGINT`    |
| `table_name`                | The SQL name of the table on which the constraint is defined.                                                                  | `VARCHAR`   |
| `table_oid`                 | Internal identifier (name) of the table object on which the constraint is defined.                                             | `BIGINT`    |
| `constraint_index`          | Indicates the position of the constraint as it appears in its table definition.                                                | `BIGINT`    |
| `constraint_type`           | Indicates the type of constraint. Applicable values are `CHECK`, `FOREIGN KEY`, `PRIMARY KEY`, `NOT NULL`, `UNIQUE`.           | `VARCHAR`   |
| `constraint_text`           | The definition of the constraint expressed as a SQL-phrase. (Not necessarily a complete or syntactically valid DDL-statement.) | `VARCHAR`   |
| `expression`                | If constraint is a check constraint, the definition of the condition being checked, otherwise `NULL`.                          | `VARCHAR`   |
| `constraint_column_indexes` | An array of table column indexes referring to the columns that appear in the constraint definition.                            | `BIGINT[]`  |
| `constraint_column_names`   | An array of table column names appearing in the constraint definition.                                                         | `VARCHAR[]` |
| `constraint_name`           | The name of the constraint.                                                                                                    | `VARCHAR`   |
| `referenced_table`          | The table referenced by the constraint.                                                                                        | `VARCHAR`   |
| `referenced_column_names`   | The column names referenced by the constraint.                                                                                 | `VARCHAR[]` |
| `constraint_check_mode`     | When a `PRIMARY KEY` or `UNIQUE` constraint is checked: `DEFERRED` or `IMMEDIATE` if it was declared with that keyword (see [Deferred Checking](../sql/constraints.md#deferred-checking)), otherwise `DEFAULT`, which is checked like `IMMEDIATE`. Always `DEFAULT` for the other constraint types. | `VARCHAR`   |

The [`information_schema.referential_constraints`](./information-schema.md#referential_constraints-referential-constraints) and [`information_schema.table_constraints`](./information-schema.md#table_constraints-table-constraints) system views provide a more standardized way to obtain metadata about constraints, but the `sdb_constraints` function also returns metadata about SereneDB internal objects.

## `sdb_coordinate_systems`

The `sdb_coordinate_systems()` function lists the available [coordinate reference systems](../sql/types/geometry.md#how-are-coordinate-reference-systems-stored-in-serenedb) (CRS) for use with the [`GEOMETRY`](../sql/types/geometry.md) data type.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_007" />

| Column          | Description                                                                                                                          | Type      |
| :-------------- | :----------------------------------------------------------------------------------------------------------------------------------- | :-------- |
| `database_name` | The name of the database that stores the CRS definition.                                                                             | `VARCHAR` |
| `database_oid`  | Internal identifier of the database that stores the CRS definition.                                                                  | `BIGINT`  |
| `schema_name`   | The SQL name of the schema that stores the CRS definition.                                                                           | `VARCHAR` |
| `schema_oid`    | Internal identifier of the schema that stores the CRS definition.                                                                    | `BIGINT`  |
| `crs_oid`       | Unique internal identifier for the CRS.                                                                                              | `BIGINT`  |
| `crs_name`      | A unique name that identifies the CRS. (Typically, this value is identical to the `auth_name` and `auth_code`, separated by a colon) | `VARCHAR` |
| `auth_name`     | The name of the authorithy that defined the CRS.                                                                                     | `VARCHAR` |
| `auth_code`     | The code that defined the CRS within its authority.                                                                                  | `VARCHAR` |
| `projjson`      | The projjson encoding of the CRS.                                                                                                    | `VARCHAR` |
| `wkt2_2019`     | The Well-Known Text (WKT) representation of the CRS.                                                                                 | `VARCHAR` |

## `sdb_databases`

The `sdb_databases()` function lists the databases of this server, the servers made with [`CREATE SERVER`](../sql/statements/create-server.md), and what the session has [attached](../sql/statements/attach.md). It doesn't connect to any of them.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_008" />

| Column          | Description                                                                                                                | Type                    |
| :-------------- | :------------------------------------------------------------------------------------------------------------------------- | :---------------------- |
| `database_name` | The name of the database or server. For an attached catalog the name that the session gave it.                             | `VARCHAR`               |
| `database_oid`  | The internal identifier of the database.                                                                                   | `BIGINT`                |
| `comment`       | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                                           | `VARCHAR`               |
| `internal`      | Always `false`.                                                                                                            | `BOOLEAN`               |
| `temporary`     | `true` for what the session attached and for a temporary database.                                                         | `BOOLEAN`               |
| `type`          | The kind of system behind the name, such as `postgres` or `iceberg`. For SereneDB databases, that value is `serenedb`.     | `VARCHAR`               |
| `readonly`      | Denotes whether the database is read-only.                                                                                 | `BOOLEAN`               |
| `options`       | The options of the `CREATE DATABASE`, `CREATE SERVER` or `ATTACH` statement, as a map of option names to their string values. Passwords are left out. | `MAP(VARCHAR, VARCHAR)` |

## `sdb_dependencies`

The `sdb_dependencies()` function lists which objects depend on which: the views that read a table, the sequence that a column's default draws from, the type of a column, the schema an object is in. Each row is one dependency between two objects. An object that uses several columns of a table has one row per column.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_037" />

| Column                     | Description                                                                                                                                    | Type      |
| :------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------- | :-------- |
| `database_name`            | The name of the database that contains the dependent object. `pg_temp` for a temporary object.                                                 | `VARCHAR` |
| `database_oid`             | Internal identifier of the database that contains the dependent object.                                                                        | `BIGINT`  |
| `schema_name`              | The SQL name of the schema that contains the dependent object.                                                                                 | `VARCHAR` |
| `schema_oid`               | Internal identifier of the schema that contains the dependent object.                                                                          | `BIGINT`  |
| `object_name`              | The SQL name of the dependent object.                                                                                                          | `VARCHAR` |
| `object_oid`               | Internal identifier of the dependent object.                                                                                                   | `BIGINT`  |
| `object_type`              | The kind of the dependent object: `table`, `view`, `index`, `sequence`, `type`, `function`, `procedure`, `trigger` or `text search dictionary`. | `VARCHAR` |
| `part_name`                | The column or constraint of the dependent object that has the dependency, `NULL` when it is the object as a whole.                             | `VARCHAR` |
| `referenced_database_name` | The name of the database that contains the referenced object. It can be another one than `database_name`.                                      | `VARCHAR` |
| `referenced_database_oid`  | Internal identifier of the database that contains the referenced object.                                                                       | `BIGINT`  |
| `referenced_schema_name`   | The SQL name of the schema that contains the referenced object, `NULL` when that object is a schema.                                           | `VARCHAR` |
| `referenced_schema_oid`    | Internal identifier of the schema that contains the referenced object.                                                                         | `BIGINT`  |
| `referenced_object_name`   | The SQL name of the referenced object.                                                                                                         | `VARCHAR` |
| `referenced_object_oid`    | Internal identifier of the referenced object.                                                                                                  | `BIGINT`  |
| `referenced_object_type`   | The kind of the referenced object, also `schema` or `server`.                                                                                  | `VARCHAR` |
| `referenced_part_name`     | The column or key of the referenced object that is used, `NULL` when it is the object as a whole.                                              | `VARCHAR` |
| `dependency_type`          | What a `DROP` of the referenced object does. `NORMAL`: it needs `CASCADE`, which drops the dependent object or part too. `AUTO`: it drops the dependent object without `CASCADE`. | `VARCHAR` |

The `pg_catalog.pg_depend` system table has the same dependencies of the current database by identifier, together with those between the parts of one object.

## `sdb_external_file_cache`

The `sdb_external_file_cache()` function lists the blocks of external files, such as Parquet files on an object store, that SereneDB has [cached](../../operate/storage.md#caching). Only a superuser can call it.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_034" />

| Column     | Description                                                             | Type      |
| :--------- | :---------------------------------------------------------------------- | :-------- |
| `path`     | The path of the file.                                                   | `VARCHAR` |
| `nr_bytes` | The size of the block in bytes.                                         | `BIGINT`  |
| `location` | Where the block starts in the file, in bytes.                           | `BIGINT`  |
| `loaded`   | `true` if the block is in memory.                                       | `BOOLEAN` |
| `spilled`  | `true` if the temporary directory holds a copy of the block.            | `BOOLEAN` |

## `sdb_functions`

The `sdb_functions()` function provides metadata about the functions (including macros) available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_011" />

| Column             | Description                                                                                                                                                                           | Type                    |
| :----------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :---------------------- |
| `database_name`    | The name of the database that contains this function.                                                                                                                                 | `VARCHAR`               |
| `database_oid`     | Internal identifier of the database containing the function.                                                                                                                          | `VARCHAR`               |
| `schema_name`      | The SQL name of the schema where the function resides.                                                                                                                                | `VARCHAR`               |
| `function_name`    | The SQL name of the function.                                                                                                                                                         | `VARCHAR`               |
| `alias_of`         | The function this one is another name for, such as `list_aggregate` for `list_aggr`, or `NULL`.                                                                                       | `VARCHAR`               |
| `function_type`    | The function kind. Value is one of: `table`, `scalar`, `aggregate`, `window`, `pragma`, `macro`, `table_macro`, `function` and `procedure` for those made with `CREATE FUNCTION` and `CREATE PROCEDURE` | `VARCHAR` |
| `description`      | Description of this function, or `NULL` if it has none.                                                                                                                               | `VARCHAR`               |
| `comment`          | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                                                                                                      | `VARCHAR`               |
| `return_type`      | The logical data type name of the returned value. Applicable for scalar, aggregate and window functions, and for scalar macros and SQL functions that declare it with `RETURNS`.      | `VARCHAR`               |
| `parameters`       | If the function has parameters, the list of parameter names.                                                                                                                          | `VARCHAR[]`             |
| `parameter_types`  | If the function has parameters, a list of logical data type names corresponding to the parameter list.                                                                                | `VARCHAR[]`             |
| `varargs`          | The name of the data type in case the function has a variable number of arguments, or `NULL` if the function does not have a variable number of arguments.                            | `VARCHAR`               |
| `macro_definition` | If this is a [macro](../sql/statements/create-macro.md), its text as it was written.                                                                                 | `VARCHAR`               |
| `has_side_effects` | `false` if this is a pure function. `true` if this function changes the database state (like sequence functions `nextval()` and `curval()`).                                          | `BOOLEAN`               |
| `internal`         | `true` if the function is built-in (defined by SereneDB), `false` if it was defined using the [`CREATE MACRO` statement](../sql/statements/create-macro.md).                 | `BOOLEAN`               |
| `temporary`        | `true` if the function was made with `CREATE TEMPORARY FUNCTION` or `CREATE TEMPORARY MACRO`.                                                                                         | `BOOLEAN`               |
| `function_oid`     | The internal identifier for this function.                                                                                                                                            | `BIGINT`                |
| `examples`         | Examples of using the function.                                                                                                                                                       | `VARCHAR[]`             |
| `stability`        | The stability of the function (`CONSISTENT`, `VOLATILE`, `CONSISTENT_WITHIN_QUERY` or `NULL`)                                                                                         | `VARCHAR`               |
| `categories`       | The categories of the function, such as `string` or `date`. The list is empty for a function without a category.                                                                      | `VARCHAR[]`             |

## `sdb_indexes`

The `sdb_indexes()` function provides metadata about secondary indexes available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_012" />

| Column          | Description                                                                                  | Type                    |
| :-------------- | :------------------------------------------------------------------------------------------- | :---------------------- |
| `database_name` | The name of the database that contains this index.                                           | `VARCHAR`               |
| `database_oid`  | Internal identifier of the database containing the index.                                    | `BIGINT`                |
| `schema_name`   | The SQL name of the schema that contains the table with the secondary index.                 | `VARCHAR`               |
| `schema_oid`    | Internal identifier of the schema object.                                                    | `BIGINT`                |
| `index_name`    | The SQL name of this secondary index.                                                        | `VARCHAR`               |
| `index_oid`     | The object identifier of this index.                                                         | `BIGINT`                |
| `table_name`    | The name of the table or view with the index.                                                | `VARCHAR`               |
| `table_oid`     | Internal identifier of the table object, `NULL` for an index on a view.                      | `BIGINT`                |
| `comment`       | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                             | `VARCHAR`               |
| `temporary`     | `true` if the index is defined on a temporary table.                                         | `BOOLEAN`               |
| `is_unique`     | `true` if the index was created with the `UNIQUE` modifier, `false` if it was not.           | `BOOLEAN`               |
| `is_primary`    | Always `false`.                                                                              | `BOOLEAN`               |
| `expressions`   | The indexed columns and expressions, such as `[id, body]`.                                   | `VARCHAR`               |
| `sql`           | The definition of the index, expressed as a `CREATE INDEX` SQL statement.                    | `VARCHAR`               |

Note that `sdb_indexes` only provides metadata about secondary indexes, i.e., those indexes created by explicit [`CREATE INDEX`](../../search/inverted-index.md#create-index) statements. Primary keys, foreign keys, and `UNIQUE` constraints are maintained using indexes, but their details are included in the `sdb_constraints()` function.

## `sdb_job_runs`

The `sdb_job_runs()` function returns the most recent runs of [jobs](../sql/statements/create-job.md#monitoring), in the order they finished: up to [`sdb_job_history_size`](../settings.md#logging-metrics-and-profiling) runs for all jobs together, 1024 by default. The runs are kept in memory, so a restart empties the list.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_030" />

| Column          | Description                                                                                         | Type          |
| :-------------- | :-------------------------------------------------------------------------------------------------- | :------------ |
| `database_name` | The name of the database that contains the job.                                                     | `VARCHAR`     |
| `schema_name`   | The SQL name of the schema that contains the job.                                                   | `VARCHAR`     |
| `job_name`      | The SQL name of the job.                                                                            | `VARCHAR`     |
| `trigger`       | `schedule` for a scheduled run, `manual` for `EXECUTE JOB`, also when another job's body runs it.   | `VARCHAR`     |
| `start_time`    | When the run started.                                                                               | `TIMESTAMPTZ` |
| `finish_time`   | When the run finished.                                                                              | `TIMESTAMPTZ` |
| `success`       | `true` if the run succeeded.                                                                        | `BOOLEAN`     |
| `error`         | The error of a failed run, `NULL` for a successful one.                                             | `VARCHAR`     |

## `sdb_jobs`

The `sdb_jobs()` function provides metadata about the [jobs](../sql/statements/create-job.md) and their run state. The run state is kept in memory: a restart resets `running`, the `last_*` columns, `run_count` and `failure_count`. [Scheduled jobs](../../analytics/scheduled-jobs.md#see-jobs-and-their-runs) shows it next to `sdb_job_runs()` for jobs that roll up, delete and archive rows.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_031" />

| Column               | Description                                                                                                                          | Type          |
| :------------------- | :----------------------------------------------------------------------------------------------------------------------------------- | :------------ |
| `database_name`      | The name of the database that contains the job.                                                                                      | `VARCHAR`     |
| `database_oid`       | Internal identifier of the database that contains the job.                                                                           | `BIGINT`      |
| `schema_name`        | The SQL name of the schema that contains the job.                                                                                    | `VARCHAR`     |
| `job_name`           | The SQL name of the job.                                                                                                             | `VARCHAR`     |
| `job_oid`            | Internal identifier of the job.                                                                                                      | `BIGINT`      |
| `schedule`           | The schedule as `CREATE JOB` takes it, such as `EVERY INTERVAL '01:00:00' OFFSET INTERVAL '00:15:00'` or `AFTER INTERVAL '00:00:30'`. | `VARCHAR`     |
| `schedule_kind`      | `EVERY` or `AFTER`.                                                                                                                  | `VARCHAR`     |
| `schedule_interval`  | The interval of the schedule.                                                                                                        | `INTERVAL`    |
| `schedule_offset`    | The `OFFSET` of the schedule, `00:00:00` without one.                                                                                | `INTERVAL`    |
| `schedule_randomize` | The `RANDOMIZE FOR` spread of the schedule, `00:00:00` without one.                                                                  | `INTERVAL`    |
| `suspended`          | `true` if the job is suspended.                                                                                                      | `BOOLEAN`     |
| `running`            | `true` while a run of the job is in progress.                                                                                        | `BOOLEAN`     |
| `next_run`           | When the next scheduled run starts, `NULL` when none is scheduled, as for a suspended job.                                           | `TIMESTAMPTZ` |
| `last_start`         | When the last run started, `NULL` before the first run.                                                                              | `TIMESTAMPTZ` |
| `last_finish`        | When the last run finished, `NULL` before the first run.                                                                             | `TIMESTAMPTZ` |
| `last_status`        | `success` or `failed` for the last run, `NULL` before the first run.                                                                 | `VARCHAR`     |
| `last_error`         | The error of the last run when it failed, otherwise `NULL`.                                                                          | `VARCHAR`     |
| `run_count`          | The number of runs, scheduled and manual, since the job was created or replaced or the server started.                               | `BIGINT`      |
| `failure_count`      | The number of those runs that failed.                                                                                                | `BIGINT`      |
| `comment`            | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                  | `VARCHAR`     |
| `body`               | What the job runs, as written in `CREATE JOB`.                                                                                       | `VARCHAR`     |
| `sql`                | The definition of the job, expressed as a `CREATE JOB` SQL statement.                                                                | `VARCHAR`     |
| `temporary`          | `true` for a job made with `CREATE TEMPORARY JOB`.                                                                                   | `BOOLEAN`     |

## `sdb_keywords`

The `sdb_keywords()` function provides metadata about SereneDB's keywords and reserved words.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_013" />

| Column             | Description                                                                                                    | Type      |
| :----------------- | :------------------------------------------------------------------------------------------------------------- | :-------- |
| `keyword_name`     | The keyword.                                                                                                   | `VARCHAR` |
| `keyword_category` | Indicates the category of the keyword. Values are `column_name`, `reserved`, `type_function` and `unreserved`. | `VARCHAR` |

## `sdb_log_contexts`

The `sdb_log_contexts()` function provides information on the contexts of SereneDB log entries.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_014" />

| Column           | Description                                                                                                                                    | Type      |
| :--------------- | :--------------------------------------------------------------------------------------------------------------------------------------------- | :-------- |
| `context_id`     | The identifier of the context. The `context_id` column in the [`sdb_logs`](#sdb_logs) table is a foreign key that points to this column. | `UBIGINT` |
| `scope`          | The scope of the context (`connection`, `database` or `file_opener`).                                                                          | `VARCHAR` |
| `connection_id`  | The identifier of the connection.                                                                                                              | `UBIGINT` |
| `transaction_id` | The identifier of the transaction.                                                                                                             | `UBIGINT` |
| `query_id`       | The identifier of the query.                                                                                                                   | `UBIGINT` |
| `thread_id`      | The identifier of the thread.                                                                                                                  | `UBIGINT` |

## `sdb_logs`

The `sdb_logs()` function returns a table of SereneDB log entries.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_015" />

| Column       | Description                                                                                                             | Type        |
| :----------- | :---------------------------------------------------------------------------------------------------------------------- | :---------- |
| `context_id` | The identifier of the context of the log entry. Foreign key to the [`sdb_log_contexts`](#sdb_log_contexts) table. | `UBIGINT`   |
| `timestamp`  | The timestamp of the log entry.                                                                                         | `TIMESTAMPTZ` |
| `type`       | The type of the log entry.                                                                                              | `VARCHAR`   |
| `log_level`  | The level of the log entry (`TRACE`, `DEBUG`, `INFO`, `WARN`, `ERROR` or `FATAL`).                                      | `VARCHAR`   |
| `message`    | The message of the log entry.                                                                                           | `VARCHAR`   |

## `sdb_memory`

The `sdb_memory()` function reports memory and temporary storage usage by tag across all databases in the process.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_016" />

| Column                    | Description                                                                                                                                                                                                                          | Type      |
| :------------------------ | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :-------- |
| `tag`                     | The memory tag. It has one of the following values: `BASE_TABLE`, `HASH_TABLE`, `PARQUET_READER`, `CSV_READER`, `ORDER_BY`, `ART_INDEX`, `COLUMN_DATA`, `METADATA`, `OVERFLOW_STRINGS`, `IN_MEMORY_TABLE`, `ALLOCATOR`, `EXTENSION`, `TRANSACTION`, `EXTERNAL_FILE_CACHE`, `WINDOW`, `OBJECT_CACHE`. | `VARCHAR` |
| `memory_usage_bytes`      | The memory used (in bytes).                                                                                                                                                                                                          | `BIGINT`  |
| `temporary_storage_bytes` | The disk storage used (in bytes).                                                                                                                                                                                                    | `BIGINT`  |

## `sdb_optimizers`

The `sdb_optimizers()` function provides metadata about the optimization rules (e.g., `expression_rewriter`, `filter_pushdown`) available in the SereneDB instance. These can be selectively turned off using the [`disabled_optimizers`](../settings.md#selectively-disabling-optimizers) setting.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_017" />

| Column | Description                        | Type      |
| :----- | :--------------------------------- | :-------- |
| `name` | The name of the optimization rule. | `VARCHAR` |

## `sdb_prepared_statements`

The `sdb_prepared_statements()` function provides metadata about the [prepared statements](../sql/prepared-statements.md) that exist in the current SereneDB session.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_018" />

| Column            | Description                                                                                                  | Type        |
| :---------------- | :----------------------------------------------------------------------------------------------------------- | :---------- |
| `name`            | The name of the prepared statement.                                                                          | `VARCHAR`   |
| `statement`       | The SQL statement.                                                                                           | `VARCHAR`   |
| `parameter_types` | One entry for each parameter of the statement, always `UNKNOWN`.                                             | `VARCHAR[]` |
| `result_types`    | The types of the columns in the table returned by the prepared statement.                                    | `VARCHAR[]` |

## `sdb_profiling_settings`

The `sdb_profiling_settings()` macro returns the current profiling-related settings from `sdb_settings()`.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_019" />

| Column        | Description                        | Type      |
| :------------ | :--------------------------------- | :-------- |
| `name`        | The name of the profiling setting. | `VARCHAR` |
| `value`       | The current value of the setting.  | `VARCHAR` |
| `description` | A description of the setting.      | `VARCHAR` |

## `sdb_reindex_runs`

The `sdb_reindex_runs()` function returns the most recent passes over [indexes on views](../../search/views.md), in the order they finished: up to [`sdb_reindex_history_size`](../../reference/settings.md#logging-metrics-and-profiling) passes for all indexes together, 1024 by default. A pass is listed once its transaction has ended. The passes are kept in memory, so a restart empties the list.

| Column            | Description                                                                          | Type          |
| :---------------- | :----------------------------------------------------------------------------------- | :------------ |
| `database_name`   | The name of the database that contains the index.                                    | `VARCHAR`     |
| `schema_name`     | The SQL name of the schema that contains the index.                                  | `VARCHAR`     |
| `index_name`      | The SQL name of the index.                                                           | `VARCHAR`     |
| `trigger`         | `job` for a `REINDEX` a job runs, such as the index's reindex job, else `manual`.    | `VARCHAR`     |
| `start_time`      | When the pass started.                                                               | `TIMESTAMPTZ` |
| `finish_time`     | When the pass finished.                                                              | `TIMESTAMPTZ` |
| `action`          | `rebuild`, `delta` or `up_to_date`.                                                  | `VARCHAR`     |
| `files_added`     | The source files the pass found added.                                               | `BIGINT`      |
| `files_changed`   | The source files the pass found changed.                                             | `BIGINT`      |
| `files_removed`   | The source files the pass found removed.                                             | `BIGINT`      |
| `files_rescanned` | The changed files the pass read again.                                               | `BIGINT`      |
| `error`           | Why the pass failed or did not take effect, else `NULL`.                             | `VARCHAR`     |

## `sdb_schemas`

The `sdb_schemas()` function provides metadata about the schemas available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_020" />

| Column          | Description                                                                                  | Type                    |
| :-------------- | :------------------------------------------------------------------------------------------- | :---------------------- |
| `oid`           | Internal identifier of the schema object.                                                    | `BIGINT`                |
| `database_name` | The name of the database that contains this schema.                                          | `VARCHAR`               |
| `database_oid`  | Internal identifier of the database containing the schema.                                   | `BIGINT`                |
| `schema_name`   | The SQL name of the schema.                                                                  | `VARCHAR`               |
| `comment`       | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                             | `VARCHAR`               |
| `internal`      | `true` if this is an internal (built-in) schema, `false` if this is a user-defined schema.   | `BOOLEAN`               |
| `temporary`     | `true` for `pg_temp`, which holds the temporary objects of the session, and for the schemas of an attached catalog. | `BOOLEAN`               |
| `sql`           | Always `NULL`                                                                                | `VARCHAR`               |

The [`information_schema.schemata`](./information-schema.md#schemata-database-catalog-and-schema) system view provides a more standardized way to obtain metadata about database schemas.

## `sdb_secret_type_parameters`

The `sdb_secret_type_parameters()` function lists the parameters that [`CREATE SECRET`](../sql/statements/create-secret.md) accepts for each secret type and provider.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_035" />

| Column           | Description                                      | Type      |
| :--------------- | :----------------------------------------------- | :-------- |
| `type`           | The name of the secret type, e.g., `s3`.         | `VARCHAR` |
| `provider`       | The name of the secret provider, e.g., `config`. | `VARCHAR` |
| `name`           | The name of the parameter.                       | `VARCHAR` |
| `parameter_type` | The data type of the parameter.                  | `VARCHAR` |
| `description`    | Always `NULL`.                                   | `VARCHAR` |

## `sdb_secret_types`

The `sdb_secret_types()` lists secret types that are supported in the current SereneDB session.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_021" />

| Column             | Description                                                 | Type      |
| :----------------- | :---------------------------------------------------------- | :-------- |
| `type`             | The name of the secret type, e.g., `s3`.                    | `VARCHAR` |
| `default_provider` | The default secret provider, e.g., `config`.                | `VARCHAR` |
| `extension`        | The built-in module the secret type belongs to, e.g., `httpfs`, or `NULL`. | `VARCHAR` |

## `sdb_secrets`

The `sdb_secrets()` function lists the persistent secrets of the server and the temporary secrets of the session. Only a superuser can call it.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_022" />

| Column          | Description                                                                                                         | Type        |
| :-------------- | :------------------------------------------------------------------------------------------------------------------ | :---------- |
| `name`          | The name of the secret.                                                                                             | `VARCHAR`   |
| `type`          | The type of the secret, e.g., `s3`, `gcs`, `r2`, `azure`.                                                           | `VARCHAR`   |
| `provider`      | The provider of the secret.                                                                                         | `VARCHAR`   |
| `persistent`    | Denotes whether the secret is persistent.                                                                           | `BOOLEAN`   |
| `scope`         | The scope of the secret.                                                                                            | `VARCHAR[]` |
| `secret_string` | Returns the content of the secret as a string. Passwords, secret keys and tokens are redacted; the [hidden options](../../data/object-storage/credentials.md#listing-secrets) are listed per type. | `VARCHAR`   |

## `sdb_sequences`

The `sdb_sequences()` function provides metadata about the sequences available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_023" />

| Column          | Description                                                                                                                         | Type                    |
| :-------------- | :---------------------------------------------------------------------------------------------------------------------------------- | :---------------------- |
| `database_name` | The name of the database that contains this sequence                                                                                | `VARCHAR`               |
| `database_oid`  | Internal identifier of the database containing the sequence.                                                                        | `BIGINT`                |
| `schema_name`   | The SQL name of the schema that contains the sequence object.                                                                       | `VARCHAR`               |
| `schema_oid`    | Internal identifier of the schema object that contains the sequence object.                                                         | `BIGINT`                |
| `sequence_name` | The SQL name that identifies the sequence within the schema.                                                                        | `VARCHAR`               |
| `sequence_oid`  | The internal identifier of this sequence object.                                                                                    | `BIGINT`                |
| `comment`       | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                                                    | `VARCHAR`               |
| `temporary`     | Whether this sequence is temporary. Temporary sequences are transient and only visible within the current connection.               | `BOOLEAN`               |
| `start_value`   | The initial value of the sequence. This value will be returned when `nextval()` is called for the very first time on this sequence. | `BIGINT`                |
| `min_value`     | The minimum value of the sequence.                                                                                                  | `BIGINT`                |
| `max_value`     | The maximum value of the sequence.                                                                                                  | `BIGINT`                |
| `increment_by`  | The value that is added to the current value of the sequence to draw the next value from the sequence.                              | `BIGINT`                |
| `cycle`         | Whether the sequence should start over when drawing the next value would result in a value outside the range.                       | `BOOLEAN`               |
| `last_value`    | The last value drawn with `nextval()` or set with `setval()`. `NULL` if no value was drawn since the sequence was created or restarted. | `BIGINT`                |
| `sql`           | The definition of this object, expressed as SQL DDL-statement.                                                                      | `VARCHAR`               |

Attributes like `temporary`, `start_value` etc. correspond to the various options available in the [`CREATE SEQUENCE`](../sql/statements/create-sequence.md) statement and are documented there in full. Note that the attributes will always be filled out in the `sdb_sequences` resultset, even if they were not explicitly specified in the `CREATE SEQUENCE` statement.

<DocCallout type="tip">

If the sequence cycles, then the sequence will start over from the boundary of its range, not necessarily from the value specified as start value.

</DocCallout>

## `sdb_settings`

The `sdb_settings()` function provides metadata about the settings available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_024" />

| Column        | Description                                     | Type      |
| :------------ | :---------------------------------------------- | :-------- |
| `name`        | Name of the setting.                            | `VARCHAR` |
| `value`       | Current value of the setting.                   | `VARCHAR` |
| `description` | A description of the setting.                   | `VARCHAR` |
| `input_type`  | The logical data type of the setting's value.   | `VARCHAR` |
| `scope`       | `GLOBAL` when the server's value applies, `LOCAL` otherwise: when the session set its own value, and always for some settings, such as `search_path` and `transaction_isolation`. | `VARCHAR` |
| `typed_value` | Current value in the setting's own type.        | `VARIANT` |

The various settings are described in the [configuration page](../settings.md).

## `sdb_stack_trace`

The `sdb_stack_trace()` function returns the call stack of every thread of the server process, one row per thread. Only a superuser may call it. On operating systems other than Linux it returns no rows.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_032" hideResult />

Each thread is briefly interrupted while its stack is read. A thread that does not report its stack within [`sdb_stack_trace_timeout`](../settings.md#logging-metrics-and-profiling) milliseconds is returned with an empty `frames` list, and a thread that exits meanwhile is left out. A thread that is still reporting its stack when that time runs out leaves every thread with an empty `frames` list, in this call and later ones, until it finishes. The server log says at debug level why a thread has an empty `frames` list. When the limit on queued signals (`ulimit -i`) is reached, the call fails with an error. Only one `sdb_stack_trace()` call collects at a time; another call waits for it. Cancelling the query or reaching `statement_timeout` stops the call while it waits and between two threads.

| Column        | Description                                                                                                                  | Type        |
| :------------ | :--------------------------------------------------------------------------------------------------------------------------- | :---------- |
| `tid`         | The thread's ID in the operating system, as `top -H` and `ps -L` show it.                                                    | `INTEGER`   |
| `thread_name` | The thread's name in the operating system. SereneDB names the threads that run queries and background work `sdb_worker`, and its network threads `sdb_io`. The main thread keeps the process name, `serened`. A thread started by another thread carries that thread's name. | `VARCHAR`   |
| `frames`      | The call stack as code addresses, innermost first: the address where the thread was interrupted, then one return address per caller. | `BIGINT[]`  |
| `symbols`     | Always `NULL`.                                                                                                               | `VARCHAR[]` |

## `sdb_subscription_errors`

The `sdb_subscription_errors()` function returns the last error of each [subscription](../sql/statements/create-subscription.md#monitoring) of the current database that has failed since the server started. An error stays listed after the subscription has recovered, until `ALTER SUBSCRIPTION` changes the subscription, `pg_stat_reset_subscription_stats()` clears it or the server restarts. You see the subscriptions of the roles you belong to, and a superuser sees all of them.

| Column              | Description                                                                             | Type          |
| :------------------ | :-------------------------------------------------------------------------------------- | :------------ |
| `subscription_name` | The name of the subscription.                                                           | `VARCHAR`     |
| `schema_name`       | The schema of the table the error happened on, `NULL` if it is not about one table.     | `VARCHAR`     |
| `table_name`        | The table the error happened on, `NULL` if it is not about one table.                   | `VARCHAR`     |
| `sqlstate`          | The SQLSTATE of the error, such as `22P02` for a value that the column can't hold.      | `VARCHAR`     |
| `error`             | The error message.                                                                      | `VARCHAR`     |
| `error_time`        | When the subscription last failed.                                                      | `TIMESTAMPTZ` |

## `sdb_tables`

The `sdb_tables()` function provides metadata about the base tables available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_025" />

| Column                   | Description                                                                                                                                                                                | Type                    |
| :----------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :---------------------- |
| `database_name`          | The name of the database that contains this table                                                                                                                                          | `VARCHAR`               |
| `database_oid`           | Internal identifier of the database containing the table.                                                                                                                                  | `BIGINT`                |
| `schema_name`            | The SQL name of the schema that contains the base table.                                                                                                                                   | `VARCHAR`               |
| `schema_oid`             | Internal identifier of the schema object that contains the base table.                                                                                                                     | `BIGINT`                |
| `table_name`             | The SQL name of the base table.                                                                                                                                                            | `VARCHAR`               |
| `table_oid`              | Internal identifier of the base table object.                                                                                                                                              | `BIGINT`                |
| `comment`                | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                                                                                                           | `VARCHAR`               |
| `internal`               | `false` if this is a user-defined table.                                                                                                                                                   | `BOOLEAN`               |
| `temporary`              | Whether this is a temporary table. Temporary tables are not persisted and only visible within the current connection.                                                                      | `BOOLEAN`               |
| `has_primary_key`        | `true` if this table object defines a `PRIMARY KEY`.                                                                                                                                       | `BOOLEAN`               |
| `estimated_size`         | The estimated number of rows in the table.                                                                                                                                                 | `BIGINT`                |
| `column_count`           | The number of columns defined by this object.                                                                                                                                              | `BIGINT`                |
| `index_count`            | The number of indexes associated with this table. This number includes all secondary indexes, as well as internal indexes generated to maintain `PRIMARY KEY` and/or `UNIQUE` constraints. | `BIGINT`                |
| `check_constraint_count` | The number of check constraints active on columns within the table.                                                                                                                        | `BIGINT`                |
| `sql`                    | The definition of this object, expressed as SQL [`CREATE TABLE`-statement](../sql/statements/create-table.md).                                                                    | `VARCHAR`               |

The [`information_schema.tables`](./information-schema.md#tables-tables-and-views) system view provides a more standardized way to obtain metadata about database tables that also includes views. But the resultset returned by `sdb_tables` contains a few columns that are not included in `information_schema.tables`.

## `sdb_temporary_files`

The `sdb_temporary_files()` function provides metadata about the temporary files SereneDB has written to disk, to offload data from memory. This function mostly exists for debugging and testing purposes.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_026" />

| Column | Description                              | Type      |
| :----- | :--------------------------------------- | :-------- |
| `path` | The name of the temporary file.          | `VARCHAR` |
| `size` | The size in bytes of the temporary file. | `BIGINT`  |

## `sdb_triggers`

The `sdb_triggers()` function provides metadata about the triggers defined on tables.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_036" />

| Column               | Description                                                                         | Type                    |
| :------------------- | :---------------------------------------------------------------------------------- | :---------------------- |
| `database_name`      | The name of the database that contains the trigger.                                 | `VARCHAR`               |
| `database_oid`       | Internal identifier of the database that contains the trigger.                      | `BIGINT`                |
| `schema_name`        | The SQL name of the schema that contains the table of the trigger.                  | `VARCHAR`               |
| `schema_oid`         | Internal identifier of the schema that contains the table of the trigger.           | `BIGINT`                |
| `trigger_name`       | The SQL name of the trigger.                                                        | `VARCHAR`               |
| `trigger_oid`        | Internal identifier of the trigger.                                                 | `BIGINT`                |
| `table_name`         | The SQL name of the table the trigger is defined on.                                | `VARCHAR`               |
| `action_timing`      | `BEFORE` or `AFTER`.                                                                | `VARCHAR`               |
| `event_manipulation` | The statement that fires the trigger: `INSERT`, `UPDATE` or `DELETE`.               | `VARCHAR`               |
| `columns`            | The columns listed after `UPDATE OF`. The list is empty for other triggers.         | `VARCHAR[]`             |
| `for_each`           | `ROW` or `STATEMENT`.                                                               | `VARCHAR`               |
| `comment`            | Always `NULL`.                                                                      | `VARCHAR`               |
| `temporary`          | `true` if the trigger is defined on a temporary table.                              | `BOOLEAN`               |
| `sql`                | The definition of the trigger, expressed as a `CREATE TRIGGER` SQL statement.       | `VARCHAR`               |

The [`information_schema.triggers`](./information-schema.md#triggers) system view provides a more standardized way to obtain metadata about triggers.

## `sdb_types`

The `sdb_types()` function provides metadata about the data types available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_027" />

| Column          | Description                                                                                                                                                                                                                                                       | Type                    |
| :-------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :---------------------- |
| `database_name` | The name of the database that contains this schema.                                                                                                                                                                                                               | `VARCHAR`               |
| `database_oid`  | Internal identifier of the database that contains the data type.                                                                                                                                                                                                  | `BIGINT`                |
| `schema_name`   | The SQL name of the schema containing the type definition.                                                                                                                                                                                                        | `VARCHAR`               |
| `schema_oid`    | Internal identifier of the schema object.                                                                                                                                                                                                                         | `BIGINT`                |
| `type_name`     | The name or alias of this data type.                                                                                                                                                                                                                              | `VARCHAR`               |
| `type_oid`      | The internal identifier of the data type object. If `NULL`, then this is an alias of the type (as identified by the value in the `logical_type` column).                                                                                                          | `BIGINT`                |
| `type_size`     | The number of bytes required to represent a value of this type in memory.                                                                                                                                                                                         | `BIGINT`                |
| `logical_type`  | The 'canonical' name of this data type. The same `logical_type` may be referenced by several types having different `type_name`s.                                                                                                                                 | `VARCHAR`               |
| `type_category` | The category to which this type belongs. Data types within the same category generally expose similar behavior when values of this type are used in expressions. For example, the `NUMERIC` type_category includes integers, decimals and floating point numbers. | `VARCHAR`               |
| `comment`       | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                                                                                                                                                                                  | `VARCHAR`               |
| `internal`      | Whether this is an internal (built-in) or a user object.                                                                                                                                                                                                          | `BOOLEAN`               |
| `temporary`     | `true` if the type was made with `CREATE TEMPORARY TYPE`.                                                                                                                                                                                                         | `BOOLEAN`               |
| `labels`        | The values of an `ENUM` type, `NULL` for other types.                                                                                                                                                                                                             | `VARCHAR[]`             |
| `parameters`    | The names of the parameters the type takes, such as `width` and `scale` for `decimal`.                                                                                                                                                                            | `VARCHAR[]`             |
| `parameter_types` | The data types of those parameters.                                                                                                                                                                                                                               | `VARCHAR[]`             |
| `varargs`       | For a type that takes any number of parameters, such as `struct`, the data type of those parameters, otherwise `NULL`.                                                                                                                                            | `VARCHAR`               |

## `sdb_variables`

The `sdb_variables()` function provides metadata about the variables available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_028" />

| Column  | Description                                | Type      |
| :------ | :----------------------------------------- | :-------- |
| `name`  | The name of the variable, e.g., `x`.       | `VARCHAR` |
| `value` | The value of the variable, e.g., `12`.     | `VARCHAR` |
| `type`  | The type of the variable, e.g., `INTEGER`. | `VARCHAR` |

## `sdb_views`

The `sdb_views()` function provides metadata about the views available in the SereneDB instance.

<SqlLogicTest id="reference/system-catalogs/sdb-functions/example_029" />

| Column          | Description                                                                                                                | Type                    |
| :-------------- | :------------------------------------------------------------------------------------------------------------------------- | :---------------------- |
| `database_name` | The name of the database that contains this view.                                                                          | `VARCHAR`               |
| `database_oid`  | Internal identifier of the database that contains this view.                                                               | `BIGINT`                |
| `schema_name`   | The SQL name of the schema where the view resides.                                                                         | `VARCHAR`               |
| `schema_oid`    | Internal identifier of the schema object that contains the view.                                                           | `BIGINT`                |
| `view_name`     | The SQL name of the view object.                                                                                           | `VARCHAR`               |
| `view_oid`      | The internal identifier of this view object.                                                                               | `BIGINT`                |
| `comment`       | A comment created by the [`COMMENT ON`](../sql/statements/comment-on.md) statement.                                                                           | `VARCHAR`               |
| `internal`      | `true` if this is an internal (built-in) view, `false` if this is a user-defined view.                                     | `BOOLEAN`               |
| `temporary`     | `true` if this is a temporary view. Temporary views are not persistent and are only visible within the current connection. | `BOOLEAN`               |
| `column_count`  | The number of columns defined by this view object.                                                                         | `BIGINT`                |
| `sql`           | The definition of this object, expressed as SQL DDL-statement.                                                             | `VARCHAR`               |
| `is_bound`      | `true` if the columns of the view are known. If `false`, `column_count` is `NULL`.                                         | `BOOLEAN`               |

The [`information_schema.tables`](./information-schema.md#tables-tables-and-views) system view provides a more standardized way to obtain metadata about database views that also includes base tables. But the resultset returned by `sdb_views` contains also definitions of internal view objects as well as a few columns that are not included in `information_schema.tables`.
