---
redirect_from:
- /docs/sql/information_schema
- /docs/sql/meta/information_schema
- /docs/preview/sql/meta/information_schema
- /docs/stable/sql/meta/information_schema
title: "information_schema: list tables and columns"
sidebar_label: information_schema
description: "Query the information_schema views in SereneDB to list the tables, columns and constraints of a database with standard SQL. Every view and its columns."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`information_schema` is a schema of read-only views that describe the objects of the current database, such as its tables, columns and constraints. The views follow the SQL standard, with the same columns as in [PostgreSQL's `information_schema`](https://www.postgresql.org/docs/18/information-schema.html), so tools and drivers that read them work with SereneDB.

Create a table and list its columns in order:

<SqlLogicTest id="reference/system-catalogs/information-schema/columns" />

The `email` column is declared `VARCHAR` and shows `text`: [`columns`](#columns-columns) explains the type names.

<a id="examples"></a>
<a id="see-also"></a>

## Query the views

- Write the schema name in every query: `information_schema` is not on the default `search_path`.
- The views describe the database you are connected to. Columns such as `table_catalog` hold its name, which [`current_catalog`](../sql/functions/catalog.md) also returns.
- Other databases on the server and databases attached with `ATTACH` are not listed. A superuser finds their objects with [`sdb_tables()`](./sdb-functions.md#sdb_tables) and the other [`sdb_` functions](./sdb-functions.md).
- [Temporary tables and views](#tables-tables-and-views) are listed only in the session they belong to.
- The `sdb_` functions also show details that the views lack, such as the `CREATE TABLE` statement of a table and its number of indexes. The [catalog functions](../sql/functions/catalog.md) return the current schema and the schemas on the search path.
- The system schemas `pg_catalog` and `information_schema` are listed too. Leave them out with `WHERE table_schema NOT IN ('pg_catalog', 'information_schema')`.
- A role sees the objects it owns or holds a privilege on, and a superuser sees all of them.
- Some views list only the objects the role owns, such as `check_constraints`, `constraint_column_usage` and `view_table_usage`.
- The views are read-only.

Changing a row fails:

<SqlLogicTest id="reference/system-catalogs/information-schema/read_only" />

### Column types

Each column of the views has one of five types that `information_schema` defines:

| Type | Holds | Based on |
| --- | --- | --- |
| `sql_identifier` | Names of objects | `name` |
| `character_data` | Other text | `character varying` |
| `cardinal_number` | Counts, lengths and positions | `integer` |
| `yes_or_no` | The text `YES` or `NO` | `character varying` |
| `time_stamp` | A point in time | `timestamp with time zone` |

<SqlLogicTest id="reference/system-catalogs/information-schema/types" />

A `yes_or_no` column holds text, so compare it with `'YES'` or `'NO'`:

<SqlLogicTest id="reference/system-catalogs/information-schema/nullable" />

<a id="views"></a>

## All views

`information_schema` holds 75 views and 4 tables:

<SqlLogicTest id="reference/system-catalogs/information-schema/catalog_contents" />

The same filter lists them by name:

<SqlLogicTest id="reference/system-catalogs/information-schema/view_names" hideResult />

The sections below group them by topic and list the columns of each in order. Five views whose names start with `_pg_` are helpers outside the SQL standard, and they are not described here. The [system table compatibility](./pg-catalog.md#information-schema) page compares each view with PostgreSQL's.

## Schemas, tables and views

### schemata {#schemata-database-catalog-and-schema}

One row for each schema of the current database. `schema_owner` names the role that owns it, and the `public` schema belongs to `pg_database_owner`. The `default_character_set_*` columns and `sql_path` are always empty.

<SqlLogicTest id="reference/system-catalogs/information-schema/schemata" />

Columns: `catalog_name`, `schema_name`, `schema_owner`, `default_character_set_catalog`, `default_character_set_schema`, `default_character_set_name`, `sql_path`

### tables {#tables-tables-and-views}

One row for each table and view. `table_type` is `BASE TABLE` for a table, `VIEW` for a view and `LOCAL TEMPORARY` for a temporary one of either kind. `is_insertable_into` is `YES` for a table and `NO` for a view.

List the tables and views outside the system schemas:

<SqlLogicTest id="reference/system-catalogs/information-schema/tables" />

SereneDB has no typed tables, so `is_typed` is `NO` and the three `user_defined_type_*` columns are empty. `self_referencing_column_name`, `reference_generation` and `commit_action` are always empty:

<SqlLogicTest id="reference/system-catalogs/information-schema/table_details" />

A session's temporary tables and temporary views are in a schema of its own, `pg_temp_` with the number of the session, and no other session sees them here. [`sdb_tables()`](./sdb-functions.md#sdb_tables) and [`sdb_views()`](./sdb-functions.md#sdb_views) show them with `pg_temp` as database and schema:

<SqlLogicTest id="reference/system-catalogs/information-schema/temporary_tables" />

Columns: `table_catalog`, `table_schema`, `table_name`, `table_type`, `self_referencing_column_name`, `reference_generation`, `user_defined_type_catalog`, `user_defined_type_schema`, `user_defined_type_name`, `is_insertable_into`, `is_typed`, `commit_action`

### views {#views-views}

One row for each view. `view_definition` holds the view's query as SereneDB stores it, with each table name qualified by its schema. A view cannot be written to, so `is_updatable`, `is_insertable_into` and the three `is_trigger_*` columns are `NO`, and `check_option` is `NONE`.

<SqlLogicTest id="reference/system-catalogs/information-schema/views" />

Columns: `table_catalog`, `table_schema`, `table_name`, `view_definition`, `check_option`, `is_updatable`, `is_insertable_into`, `is_trigger_updatable`, `is_trigger_deletable`, `is_trigger_insertable_into`

### columns {#columns-columns}

One row for each column of a table or view, numbered from 1 by `ordinal_position`.

- `data_type` names the type as PostgreSQL clients know it, and `udt_name` names the exact type. [Data type compatibility](../postgresql-compatibility/data-types.md) says which PostgreSQL types SereneDB supports.
- `VARCHAR`, `CHAR` and `TEXT` columns show `text`. Their `character_maximum_length` is empty, since SereneDB does not enforce a declared length.
- `character_octet_length` is 1073741824, which is 1 GB, for every text column, whatever length it declares. A text value can be longer, up to the string size in [Limits](../limits.md). For the other types, `character_octet_length` is empty.
- `BIT` columns show `bit varying`, and their `character_maximum_length` is empty too: SereneDB ignores a length such as `BIT(8)`, as [Bit strings](../sql/types/binary.md#bit-strings) explains.
- An array column shows `ARRAY`, and its `udt_name` is the name of the array type, such as `_text` for `TEXT[]`. [`element_types`](#element_types) gives the type of the elements.
- A column of an enum, or of a struct type created with `CREATE TYPE`, shows `USER-DEFINED`, with the type's name in `udt_name`. A column declared as `STRUCT(...)` shows `record`.
- `numeric_precision` counts bits for integer and floating-point types, where `numeric_precision_radix` is 2. For `NUMERIC` it counts decimal digits, the radix is 10, and `numeric_scale` gives the digits after the decimal point.
- `datetime_precision` gives the digits of fractional seconds: 6 for timestamps, times and intervals, and 0 for dates. It is `NULL` for the other types.
- `collation_name` names the collation of a column declared with `COLLATE`, such as `nocase`. A column with a combined collation such as `NOCASE.NOACCENT` shows none.
- `column_default` holds the default expression as text.
- `is_generated` is `ALWAYS` for a generated column, whose expression is in `generation_expression`, and `NEVER` for the others.
- `is_identity` is always `NO`, since SereneDB has no identity columns.
- `is_updatable` is `YES` for the column of a table and `NO` for the column of a view.

<SqlLogicTest id="reference/system-catalogs/information-schema/data_types" />

The lengths of text, bit string and `BYTEA` columns:

<SqlLogicTest id="reference/system-catalogs/information-schema/lengths" />

Columns: `table_catalog`, `table_schema`, `table_name`, `column_name`, `ordinal_position`, `column_default`, `is_nullable`, `data_type`, `character_maximum_length`, `character_octet_length`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `domain_catalog`, `domain_schema`, `domain_name`, `udt_catalog`, `udt_schema`, `udt_name`, `scope_catalog`, `scope_schema`, `scope_name`, `maximum_cardinality`, `dtd_identifier`, `is_self_referencing`, `is_identity`, `identity_generation`, `identity_start`, `identity_increment`, `identity_maximum`, `identity_minimum`, `identity_cycle`, `is_generated`, `generation_expression`, `is_updatable`

### column_column_usage

For each generated column, the columns its expression reads: `column_name` is the column read and `dependent_column` the generated one.

Columns: `table_catalog`, `table_schema`, `table_name`, `column_name`, `dependent_column`

### column_udt_usage

Each column with the type it has, for the types the role owns. A superuser sees every column.

Columns: `udt_catalog`, `udt_schema`, `udt_name`, `table_catalog`, `table_schema`, `table_name`, `column_name`

### view_table_usage

The tables and views that each view reads.

Columns: `view_catalog`, `view_schema`, `view_name`, `table_catalog`, `table_schema`, `table_name`

### view_column_usage

The columns that each view reads.

Columns: `view_catalog`, `view_schema`, `view_name`, `table_catalog`, `table_schema`, `table_name`, `column_name`

### view_routine_usage

The user-defined functions that each view calls.

Columns: `table_catalog`, `table_schema`, `table_name`, `specific_catalog`, `specific_schema`, `specific_name`

## Constraints

### table_constraints {#table_constraints-table-constraints}

One row for each constraint on a table that the role owns or holds a privilege other than `SELECT` on. `constraint_type` is `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY` or `CHECK`.

- Each `NOT NULL` column, the columns of a primary key included, has a `CHECK` constraint named `<table>_<column>_not_null`.
- Constraints are always enforced and never deferrable: `enforced` is `YES`, and `is_deferrable` and `initially_deferred` are `NO`.
- `nulls_distinct` is `YES` for a `UNIQUE` constraint and empty for the other types.

<SqlLogicTest id="reference/system-catalogs/information-schema/table_constraints" />

Columns: `constraint_catalog`, `constraint_schema`, `constraint_name`, `table_catalog`, `table_schema`, `table_name`, `constraint_type`, `is_deferrable`, `initially_deferred`, `enforced`, `nulls_distinct`

### check_constraints

The condition of each `CHECK` constraint, in `check_clause`. A `NOT NULL` constraint shows as `<column> IS NOT NULL`.

<SqlLogicTest id="reference/system-catalogs/information-schema/check_constraints" />

Columns: `constraint_catalog`, `constraint_schema`, `constraint_name`, `check_clause`

### key_column_usage {#key_column_usage-key-column-usage}

The columns of each primary key, unique constraint and foreign key, numbered from 1 by `ordinal_position` within the constraint. For a foreign key, `position_in_unique_constraint` gives the position of the referenced column in the key it references. For a primary key or a unique constraint, it is empty:

<SqlLogicTest id="reference/system-catalogs/information-schema/key_columns" />

Columns: `constraint_catalog`, `constraint_schema`, `constraint_name`, `table_catalog`, `table_schema`, `table_name`, `column_name`, `ordinal_position`, `position_in_unique_constraint`

### referential_constraints {#referential_constraints-referential-constraints}

One row for each foreign key, with the primary key or unique constraint it references in `unique_constraint_name`. `match_option` is `NONE`. `update_rule` and `delete_rule` are `NO ACTION`: a foreign key with `CASCADE`, `SET NULL` or `SET DEFAULT` is refused.

Join it to `key_column_usage` twice to pair each foreign key column with the column it references:

<SqlLogicTest id="reference/system-catalogs/information-schema/foreign_keys" />

`RESTRICT` is accepted and works as `NO ACTION` does: both refuse to delete or change a key that rows still reference. A foreign key declared with `RESTRICT` shows `NO ACTION` too:

<SqlLogicTest id="reference/system-catalogs/information-schema/restrict" />

Columns: `constraint_catalog`, `constraint_schema`, `constraint_name`, `unique_constraint_catalog`, `unique_constraint_schema`, `unique_constraint_name`, `match_option`, `update_rule`, `delete_rule`

### constraint_column_usage {#constraint_column_usage-constraint-column-usage}

The columns each constraint uses: the columns a `CHECK`, `UNIQUE` or primary key constraint covers, and the columns a foreign key references.

Columns: `table_catalog`, `table_schema`, `table_name`, `column_name`, `constraint_catalog`, `constraint_schema`, `constraint_name`

### constraint_table_usage

The table of each primary key and unique constraint, and the table each foreign key references. `CHECK` constraints are not listed.

Columns: `table_catalog`, `table_schema`, `table_name`, `constraint_catalog`, `constraint_schema`, `constraint_name`

### check_constraint_routine_usage

Always empty.

Columns: `constraint_catalog`, `constraint_schema`, `constraint_name`, `specific_catalog`, `specific_schema`, `specific_name`

## Functions, triggers and sequences

### routines

One row for each function and procedure: the built-in ones, and those created with `CREATE FUNCTION`, `CREATE MACRO` and `CREATE PROCEDURE`.

- `routine_type` is `FUNCTION` or `PROCEDURE`, and empty for aggregate and window functions.
- `data_type` is the type a function returns, and `routine_definition` holds its body.
- `specific_name` is unique for each function, overloads included, and joins `routines` to `parameters` and the other views about functions.

<SqlLogicTest id="reference/system-catalogs/information-schema/routines" />

Columns: `specific_catalog`, `specific_schema`, `specific_name`, `routine_catalog`, `routine_schema`, `routine_name`, `routine_type`, `module_catalog`, `module_schema`, `module_name`, `udt_catalog`, `udt_schema`, `udt_name`, `data_type`, `character_maximum_length`, `character_octet_length`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `type_udt_catalog`, `type_udt_schema`, `type_udt_name`, `scope_catalog`, `scope_schema`, `scope_name`, `maximum_cardinality`, `dtd_identifier`, `routine_body`, `routine_definition`, `external_name`, `external_language`, `parameter_style`, `is_deterministic`, `sql_data_access`, `is_null_call`, `sql_path`, `schema_level_routine`, `max_dynamic_result_sets`, `is_user_defined_cast`, `is_implicitly_invocable`, `security_type`, `to_sql_specific_catalog`, `to_sql_specific_schema`, `to_sql_specific_name`, `as_locator`, `created`, `last_altered`, `new_savepoint_level`, `is_udt_dependent`, `result_cast_from_data_type`, `result_cast_as_locator`, `result_cast_char_max_length`, `result_cast_char_octet_length`, `result_cast_char_set_catalog`, `result_cast_char_set_schema`, `result_cast_char_set_name`, `result_cast_collation_catalog`, `result_cast_collation_schema`, `result_cast_collation_name`, `result_cast_numeric_precision`, `result_cast_numeric_precision_radix`, `result_cast_numeric_scale`, `result_cast_datetime_precision`, `result_cast_interval_type`, `result_cast_interval_precision`, `result_cast_type_udt_catalog`, `result_cast_type_udt_schema`, `result_cast_type_udt_name`, `result_cast_scope_catalog`, `result_cast_scope_schema`, `result_cast_scope_name`, `result_cast_maximum_cardinality`, `result_cast_dtd_identifier`

### parameters

The arguments of each function and procedure, numbered from 1 by `ordinal_position`, with their names, modes and types.

Columns: `specific_catalog`, `specific_schema`, `specific_name`, `ordinal_position`, `parameter_mode`, `is_result`, `as_locator`, `parameter_name`, `data_type`, `character_maximum_length`, `character_octet_length`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `udt_catalog`, `udt_schema`, `udt_name`, `scope_catalog`, `scope_schema`, `scope_name`, `maximum_cardinality`, `dtd_identifier`, `parameter_default`

### routine_table_usage

The tables that each user-defined function reads.

Columns: `specific_catalog`, `specific_schema`, `specific_name`, `routine_catalog`, `routine_schema`, `routine_name`, `table_catalog`, `table_schema`, `table_name`

### routine_sequence_usage

The sequences that each user-defined function uses.

Columns: `specific_catalog`, `specific_schema`, `specific_name`, `routine_catalog`, `routine_schema`, `routine_name`, `sequence_catalog`, `sequence_schema`, `sequence_name`

### routine_routine_usage

The user-defined functions that each user-defined function calls. `routine_name` holds the `specific_name` of the function called.

Columns: `specific_catalog`, `specific_schema`, `specific_name`, `routine_catalog`, `routine_schema`, `routine_name`

### routine_column_usage

Always empty.

Columns: `specific_catalog`, `specific_schema`, `specific_name`, `routine_catalog`, `routine_schema`, `routine_name`, `table_catalog`, `table_schema`, `table_name`, `column_name`

### triggers

One row for each trigger, with the event that fires it in `event_manipulation` and `BEFORE` or `AFTER` in `action_timing`. `action_orientation` is `ROW` or `STATEMENT`, and `action_statement` holds the statement the trigger runs.

Columns: `trigger_catalog`, `trigger_schema`, `trigger_name`, `event_manipulation`, `event_object_catalog`, `event_object_schema`, `event_object_table`, `action_order`, `action_condition`, `action_statement`, `action_orientation`, `action_timing`, `action_reference_old_table`, `action_reference_new_table`, `action_reference_old_row`, `action_reference_new_row`, `created`

### triggered_update_columns

The columns listed after `UPDATE OF` in a trigger.

Columns: `trigger_catalog`, `trigger_schema`, `trigger_name`, `event_object_catalog`, `event_object_schema`, `event_object_table`, `event_object_column`

### sequences

One row for each sequence, with its type, start value, bounds and increment. `cycle_option` is `YES` for a sequence created with `CYCLE`.

<SqlLogicTest id="reference/system-catalogs/information-schema/sequences" />

Columns: `sequence_catalog`, `sequence_schema`, `sequence_name`, `data_type`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `start_value`, `minimum_value`, `maximum_value`, `increment`, `cycle_option`

## Types and collations

### element_types

The element type of each array in use, such as an array column or an array parameter of a function. Join it to `columns` on `dtd_identifier` to find the element type of an array column:

<SqlLogicTest id="reference/system-catalogs/information-schema/element_types" />

Columns: `object_catalog`, `object_schema`, `object_name`, `object_type`, `collection_type_identifier`, `data_type`, `character_maximum_length`, `character_octet_length`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `udt_catalog`, `udt_schema`, `udt_name`, `scope_catalog`, `scope_schema`, `scope_name`, `maximum_cardinality`, `dtd_identifier`

### user_defined_types

One row for each type created with `CREATE TYPE` as a `STRUCT`, a `TUPLE` or a list of fields, such as `CREATE TYPE pair AS (a INTEGER, b TEXT)`.

Columns: `user_defined_type_catalog`, `user_defined_type_schema`, `user_defined_type_name`, `user_defined_type_category`, `is_instantiable`, `is_final`, `ordering_form`, `ordering_category`, `ordering_routine_catalog`, `ordering_routine_schema`, `ordering_routine_name`, `reference_type`, `data_type`, `character_maximum_length`, `character_octet_length`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `source_dtd_identifier`, `ref_dtd_identifier`

### attributes

The fields of each type in `user_defined_types`, numbered from 1 by `ordinal_position`.

Columns: `udt_catalog`, `udt_schema`, `udt_name`, `attribute_name`, `ordinal_position`, `attribute_default`, `is_nullable`, `data_type`, `character_maximum_length`, `character_octet_length`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `attribute_udt_catalog`, `attribute_udt_schema`, `attribute_udt_name`, `scope_catalog`, `scope_schema`, `scope_name`, `maximum_cardinality`, `dtd_identifier`, `is_derived_reference_attribute`

### domains

The five domains of the [column types](#column-types) above, each domain created with [`CREATE DOMAIN`](../sql/statements/create-domain.md), and each type created with `CREATE TYPE` as another type or as a `UNION`, such as `CREATE TYPE quantity AS INTEGER`. In [`columns`](#columns-columns), a column declared with such a type or with a domain shows the type it stands for, and the name of the domain in `domain_name`.

Columns: `domain_catalog`, `domain_schema`, `domain_name`, `data_type`, `character_maximum_length`, `character_octet_length`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `domain_default`, `udt_catalog`, `udt_schema`, `udt_name`, `scope_catalog`, `scope_schema`, `scope_name`, `maximum_cardinality`, `dtd_identifier`

### domain_udt_usage

The type each domain is based on, for the types the role owns.

Columns: `udt_catalog`, `udt_schema`, `udt_name`, `domain_catalog`, `domain_schema`, `domain_name`

### column_domain_usage

The columns whose type is one of the [`domains`](#domains), for the domains the role owns. The columns of `information_schema` itself are among them.

Columns: `domain_catalog`, `domain_schema`, `domain_name`, `table_catalog`, `table_schema`, `table_name`, `column_name`

### domain_constraints

The constraints of the domains created with `CREATE DOMAIN`, for the domains the role owns or may use.

Columns: `constraint_catalog`, `constraint_schema`, `constraint_name`, `domain_catalog`, `domain_schema`, `domain_name`, `is_deferrable`, `initially_deferred`

### data_type_privileges

The objects whose types the other views describe, such as tables, domains and functions. Join it to those views on `dtd_identifier`.

Columns: `object_catalog`, `object_schema`, `object_name`, `object_type`, `dtd_identifier`

### collations

One row for each [collation](../sql/expressions/collations.md), such as `nocase`, `de` and `C`. `pad_attribute` is `NO PAD`.

Columns: `collation_catalog`, `collation_schema`, `collation_name`, `pad_attribute`

### collation_character_set_applicability

The character set each collation applies to, which is always `UTF8`.

Columns: `collation_catalog`, `collation_schema`, `collation_name`, `character_set_catalog`, `character_set_schema`, `character_set_name`

### character_sets {#character_sets-character-sets}

One row for the encoding of the database: `character_set_name` and `form_of_use` are `UTF8`, and `character_repertoire` is `UCS`. `character_set_catalog` and `character_set_schema` are empty. `default_collate_catalog` holds the name of the current database, and `default_collate_schema` and `default_collate_name` are empty.

<SqlLogicTest id="reference/system-catalogs/information-schema/character_sets" />

Columns: `character_set_catalog`, `character_set_schema`, `character_set_name`, `character_repertoire`, `form_of_use`, `default_collate_catalog`, `default_collate_schema`, `default_collate_name`

### transforms

Always empty.

Columns: `udt_catalog`, `udt_schema`, `udt_name`, `specific_catalog`, `specific_schema`, `specific_name`, `group_name`, `transform_type`

## Privileges and roles

The views below list [privileges](../../operate/security/privileges.md) granted to or by a role the current role can act as, and those granted to `PUBLIC`. Grant a role a privilege on one table, and that table is all the role sees in `tables`:

<SqlLogicTest id="reference/system-catalogs/information-schema/privileges" />

### table_privileges

One row for each privilege granted on a table or view.

<SqlLogicTest id="reference/system-catalogs/information-schema/grants" />

Columns: `grantor`, `grantee`, `table_catalog`, `table_schema`, `table_name`, `privilege_type`, `is_grantable`, `with_hierarchy`

### column_privileges

One row for each privilege on a column. A privilege granted on a whole table appears once for each of its columns.

Columns: `grantor`, `grantee`, `table_catalog`, `table_schema`, `table_name`, `column_name`, `privilege_type`, `is_grantable`

### routine_privileges

The `EXECUTE` privileges on functions and procedures.

Columns: `grantor`, `grantee`, `specific_catalog`, `specific_schema`, `specific_name`, `routine_catalog`, `routine_schema`, `routine_name`, `privilege_type`, `is_grantable`

### udt_privileges

The privileges on types, whose `privilege_type` is `TYPE USAGE`.

Columns: `grantor`, `grantee`, `udt_catalog`, `udt_schema`, `udt_name`, `privilege_type`, `is_grantable`

### usage_privileges

The `USAGE` privileges on other objects, such as collations and foreign servers.

Columns: `grantor`, `grantee`, `object_catalog`, `object_schema`, `object_name`, `object_type`, `privilege_type`, `is_grantable`

### role_table_grants

The rows of `table_privileges` whose grantor or grantee is a role the current role can act as.

Columns: `grantor`, `grantee`, `table_catalog`, `table_schema`, `table_name`, `privilege_type`, `is_grantable`, `with_hierarchy`

### role_column_grants

The rows of `column_privileges` whose grantor or grantee is a role the current role can act as.

Columns: `grantor`, `grantee`, `table_catalog`, `table_schema`, `table_name`, `column_name`, `privilege_type`, `is_grantable`

### role_routine_grants

The rows of `routine_privileges` whose grantor or grantee is a role the current role can act as.

Columns: `grantor`, `grantee`, `specific_catalog`, `specific_schema`, `specific_name`, `routine_catalog`, `routine_schema`, `routine_name`, `privilege_type`, `is_grantable`

### role_udt_grants

The rows of `udt_privileges` whose grantor or grantee is a role the current role can act as.

Columns: `grantor`, `grantee`, `udt_catalog`, `udt_schema`, `udt_name`, `privilege_type`, `is_grantable`

### role_usage_grants

The rows of `usage_privileges` whose grantor or grantee is a role the current role can act as.

Columns: `grantor`, `grantee`, `object_catalog`, `object_schema`, `object_name`, `object_type`, `privilege_type`, `is_grantable`

### enabled_roles

The roles the current role can act as: itself and the roles it is a member of. A superuser can act as every role.

Columns: `role_name`

### applicable_roles

The [role memberships](../../operate/security/role-membership.md) of the roles the current role can act as. `is_grantable` is `YES` for a membership held with `ADMIN OPTION`.

Columns: `grantee`, `role_name`, `is_grantable`

### administrable_role_authorizations

The memberships of `applicable_roles` held with `ADMIN OPTION`.

Columns: `grantee`, `role_name`, `is_grantable`

## Foreign servers

### foreign_data_wrappers

The foreign data wrappers that [`CREATE SERVER`](../sql/statements/create-server.md) takes:

- `clickhouse_fdw`
- `iceberg_fdw`
- `postgres_fdw`
- `serenedb_fdw`

Columns: `foreign_data_wrapper_catalog`, `foreign_data_wrapper_name`, `authorization_identifier`, `library_name`, `foreign_data_wrapper_language`

### foreign_data_wrapper_options

Always empty: the foreign data wrappers have no options.

Columns: `foreign_data_wrapper_catalog`, `foreign_data_wrapper_name`, `option_name`, `option_value`

### foreign_servers

One row for each server created with `CREATE SERVER` that the role owns or may use.

Columns: `foreign_server_catalog`, `foreign_server_name`, `foreign_data_wrapper_catalog`, `foreign_data_wrapper_name`, `foreign_server_type`, `foreign_server_version`, `authorization_identifier`

### foreign_server_options

The options of each server. `option_value` is empty unless the current role is a superuser.

Columns: `foreign_server_catalog`, `foreign_server_name`, `option_name`, `option_value`

### foreign_tables

Always empty: SereneDB has no `CREATE FOREIGN TABLE`.

Columns: `foreign_table_catalog`, `foreign_table_schema`, `foreign_table_name`, `foreign_server_catalog`, `foreign_server_name`

### foreign_table_options

Always empty, as `foreign_tables` is.

Columns: `foreign_table_catalog`, `foreign_table_schema`, `foreign_table_name`, `option_name`, `option_value`

### column_options

Always empty, as `foreign_tables` is.

Columns: `table_catalog`, `table_schema`, `table_name`, `column_name`, `option_name`, `option_value`

### user_mappings

Always empty: SereneDB has no `CREATE USER MAPPING`.

Columns: `authorization_identifier`, `foreign_server_catalog`, `foreign_server_name`

### user_mapping_options

Always empty, as `user_mappings` is.

Columns: `authorization_identifier`, `foreign_server_catalog`, `foreign_server_name`, `option_name`, `option_value`

## Property graphs

These views describe the graphs that [`CREATE PROPERTY GRAPH`](../sql/statements/create-property-graph.md) defines. An element table is a vertex or edge table of a graph, named in it by its alias.

### property_graphs

One row for each property graph.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`

### pg_element_tables

One row for each element table of a graph. `element_table_kind` is `VERTEX` or `EDGE`, and `table_catalog`, `table_schema` and `table_name` name the table behind the alias. `element_table_definition` is always NULL.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `element_table_alias`, `element_table_kind`, `table_catalog`, `table_schema`, `table_name`, `element_table_definition`

### pg_element_table_key_columns

The key columns of each element table, with `ordinal_position` giving a column's place in the key.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `element_table_alias`, `column_name`, `ordinal_position`

### pg_edge_table_components

How each edge table joins its two vertex tables. `edge_end` is `SOURCE` or `DESTINATION`, and each row pairs a column of the edge table with the vertex table column it references, at `ordinal_position` in the key.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `edge_table_alias`, `vertex_table_alias`, `edge_end`, `edge_table_column_name`, `vertex_table_column_name`, `ordinal_position`

### pg_element_table_labels

The labels of each element table.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `element_table_alias`, `label_name`

### pg_element_table_properties

The properties of each element table, with the expression that computes each one from the table's columns: a column name, or an expression such as `(a + b)`.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `element_table_alias`, `property_name`, `property_expression`

### pg_labels

One row for each label of a graph.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `label_name`

### pg_label_properties

The properties of each label.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `label_name`, `property_name`

### pg_property_data_types

The type of each property of a graph, in the type columns that [`columns`](#columns-columns) has.

Columns: `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `property_name`, `data_type`, `character_maximum_length`, `character_octet_length`, `character_set_catalog`, `character_set_schema`, `character_set_name`, `collation_catalog`, `collation_schema`, `collation_name`, `numeric_precision`, `numeric_precision_radix`, `numeric_scale`, `datetime_precision`, `interval_type`, `interval_precision`, `user_defined_type_catalog`, `user_defined_type_schema`, `user_defined_type_name`, `scope_catalog`, `scope_schema`, `scope_name`, `maximum_cardinality`, `dtd_identifier`

### pg_property_graph_privileges

The `SELECT` privilege on each graph: one row for its owner and one for each role it is granted to, with `grantee` `PUBLIC` for a grant to every role.

Columns: `grantor`, `grantee`, `property_graph_catalog`, `property_graph_schema`, `property_graph_name`, `privilege_type`, `is_grantable`

## SQL implementation

### information_schema_catalog_name

One row with the name of the current database.

Columns: `catalog_name`

### sql_implementation_info

Facts about the server, each in `integer_value` or `character_value`. `DBMS NAME` and `DBMS VERSION` name SereneDB and its release:

<SqlLogicTest id="reference/system-catalogs/information-schema/implementation_info" />

Columns: `implementation_info_id`, `implementation_info_name`, `integer_value`, `character_value`, `comments`

### sql_sizing

Limits of the server. The name lengths are listed as 63 characters, with the comment that SereneDB keeps longer names in full.

Columns: `sizing_id`, `sizing_name`, `supported_value`, `comments`

### sql_parts

The parts of the SQL standard, each with `is_supported` set to `NO`.

Columns: `feature_id`, `feature_name`, `is_supported`, `is_verified_by`, `comments`

### sql_features

The features of the SQL standard, each with the support state that PostgreSQL lists for it.

Columns: `feature_id`, `feature_name`, `sub_feature_id`, `sub_feature_name`, `is_supported`, `is_verified_by`, `comments`
