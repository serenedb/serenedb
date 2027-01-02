---
redirect_from:
    - /docs/security/privileges
title: "Privileges: grant and revoke access"
sidebar_label: Privileges
description: "Grant and revoke privileges on tables, schemas and functions in SereneDB. Restrict access by column, transfer ownership and use predefined roles."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

Every database object has an owner and an access-control list. The owner — normally the role that created the object — holds every privilege on it from the start; everyone else has only what has been granted to them (directly, through [role membership](./role-membership.md), or through `PUBLIC`). An owner that revokes a privilege from itself loses it, and may grant it back, since the owner always holds the right to grant every privilege on its objects.

The owner holds all privileges from the start:

<SqlLogicTest id="operate/security/privileges/example_001" />

## Granting privileges

[`GRANT`](../../reference/sql/statements/grant.md) gives a privilege on an object to a role, and the `has_*_privilege` functions inspect the result:

<SqlLogicTest id="operate/security/privileges/example_002" />

Privileges are enforced on every query. Acting as the role, reading works and writing is refused:

<SqlLogicTest id="operate/security/privileges/example_003" />

## Available privileges

| Object | Privileges |
|---|---|
| `TABLE` (default) | `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES`, `TRIGGER`, `MAINTAIN` |
| `SEQUENCE` | `USAGE`, `SELECT`, `UPDATE` |
| `FUNCTION` | `EXECUTE` |
| `DATABASE` | `CREATE`, `CONNECT`, `TEMPORARY` |
| `SCHEMA` | `CREATE`, `USAGE` |
| `TYPE` | `USAGE` |
| `FOREIGN SERVER` | `USAGE` |
| `FOREIGN DATA WRAPPER` | `USAGE` |
| `SECRET` | `USAGE` |

`ALL PRIVILEGES` grants everything applicable to the object type.

Each overload of a function or procedure has its own owner and privileges: `GRANT EXECUTE ON FUNCTION f(integer) TO dev` lets `dev` call `f(integer)` and no other `f`, and a name with several overloads needs its argument list in `GRANT`, `REVOKE`, `ALTER FUNCTION ... OWNER TO` and `DROP FUNCTION`. `pg_proc` lists each overload with its own `oid`, `proowner` and `proacl`, and `DROP OWNED` and `REASSIGN OWNED` act on each overload by its own owner.

A statement's table and column privileges are checked once it is fully analyzed, so a statement that also names a column or table that does not exist reports that error rather than the missing privilege.

`USAGE` on a schema is needed to use any object in it: a role with `SELECT` on `s.t` but neither `USAGE` nor `CREATE` on `s` gets the error that schema `s` does not exist, where PostgreSQL reports `permission denied for schema s`. With `CREATE` alone, SereneDB reports that too. As in PostgreSQL, `public` grants `USAGE` to everyone, and a view reads its sources with its owner's privileges, so reading through a view needs `USAGE` only on the view's own schema, and so does describing its columns. The expressions a table stores, its column defaults, `CHECK` constraints, generated columns and index expressions, need no `USAGE` on the schemas they name from a role that inserts or updates rows; that role still needs `USAGE` or `UPDATE` on a sequence a default advances and `EXECUTE` on the functions they call. Index expressions run when a row is inserted or an update changes a column an index uses, so only those writes need `EXECUTE` on the functions in them.

A statement that runs such an expression for the rows a table already has needs `EXECUTE` too: `ALTER TABLE` on the functions in a `USING` expression, in the `DEFAULT` of a column it adds, and in a `CHECK` constraint it adds or validates. For `CREATE INDEX`, it is the owner of the table who needs `EXECUTE` on the functions in the index.

[`CREATE SCHEMA`](../../reference/sql/statements/create-schema.md) shows how to create a schema and grant `USAGE` on it.

`USAGE` on a [foreign server](../../reference/sql/statements/create-server.md#privileges) is checked whenever a query reads through it, in any database. Creating a server needs `USAGE` on its foreign-data wrapper, which only superusers hold until one grants it with `GRANT USAGE ON FOREIGN DATA WRAPPER`. Such a grant counts in every database and lets the role create `postgres_fdw` servers that connect wherever their options point, with a password of their own and no secrets or server files; the [rules for servers owned by roles without `SUPERUSER`](../../reference/sql/statements/create-server.md#servers-owned-by-roles-without-superuser) list what such a server may set.

`USAGE` on a persistent [secret](../../data/object-storage/credentials.md#grant-usage) lets a role read and write the URLs in the secret's scope, and only them, with the secret's credentials.

`USAGE` on a type lets a role declare it: as the type of a column of a table, a view or `CREATE TABLE AS`, of a column added or changed with `ALTER TABLE`, of an attribute of a composite type, and of a parameter or result of a function or procedure it creates. An array of a type takes the element type's `USAGE`. Without it, the statement reports `permission denied for type name`; casts in queries and in function bodies need no `USAGE`. `PUBLIC` holds `USAGE` on every built-in type, and on every other type until it is revoked.

Every role may create functions, procedures and macros in `sql`, the language of a function or macro written without a `LANGUAGE` clause.

Built-in objects have fixed privileges: the catalogs in `pg_catalog` and `information_schema`, these two schemas, and the built-in functions, types and languages refuse `GRANT` and `REVOKE` with an error such as `permission denied for function lower`, and `GRANT ... ON ALL ... IN SCHEMA` leaves them out. Every role may use them, except the catalogs only superusers may read, such as `pg_authid`, and the functions listed under [superuser-only operations](#superuser-only-operations).

`CONNECT` on a database is checked when a session connects to it, when `USE`, `SET schema` or `SET search_path` names it, and again whenever a statement reads, creates, changes or drops anything in it, however the statement names the object: by a qualified name, through the search path, or through a function such as `seq_scan`. Revoking `CONNECT` therefore also stops access from sessions connected to other databases, including sessions whose search path already names it and sessions that chose it with `USE`: from their next statement on, a name without a database reports `permission denied for database`. A name that says such a database works as [one that does not exist](#what-other-roles-can-see). Only the database that a session is connected to stays usable until the session ends, as in PostgreSQL. `VACUUM` and `REINDEX` need `CONNECT` on the database they work on, and `pg_database_size` needs it unless the role has the privileges of `pg_read_all_stats`, which also lets it call `pg_tablespace_size` on `pg_global`.

`TEMPORARY` on the database the session is connected to lets a role create temporary tables, views, sequences and types, including the temporary type a `PIVOT` without an `IN` list creates. Every role has it unless it is revoked from `PUBLIC`; without it, creating one reports `permission denied to create temporary tables in database "name"`. A temporary object belongs to the role that created it.

## Column privileges

`SELECT`, `INSERT` and `UPDATE` can be restricted to specific columns. A column grant does not confer the table-level privilege:

<SqlLogicTest id="operate/security/privileges/example_004" />

A view's columns can be granted `SELECT` the same way: the grantee may read those columns of the view, and a query that names no column, such as `SELECT count(*)`, needs `SELECT` on at least one of them. `CREATE OR REPLACE VIEW` keeps the column grants of the columns it keeps.

## Grant options

With `WITH GRANT OPTION`, the grantee may pass the privilege on to others:

<SqlLogicTest id="operate/security/privileges/example_005" />

### Reading the ACL

An object's access-control list is stored in its catalog `*acl` column (`relacl` for tables) as an array of `aclitem`s in PostgreSQL's format — `grantee=privileges/grantor`, where an empty grantee means `PUBLIC` and a trailing `*` marks a privilege held **with grant option**:

<SqlLogicTest id="operate/security/privileges_advanced/example_001" />

The grantee can then pass the privilege on:

<SqlLogicTest id="operate/security/privileges_advanced/example_002" />

An object whose `*acl` column is `NULL` has its default privileges, such as `EXECUTE` for `PUBLIC` on a function. Once every grant on it is revoked, the column shows an empty list, `{}`: no role holds a privilege on the object, `PUBLIC` included, apart from its owner and superusers.

## PUBLIC

`PUBLIC` is a pseudo-role meaning every role, present and future:

<SqlLogicTest id="operate/security/privileges/example_006" />

## Revoking

[`REVOKE`](../../reference/sql/statements/revoke.md) removes grants — but only the grants made by the role it revokes as: the revoker, or the role whose grant options it inherits, picked as for `GRANT`. Revoking a direct grant does not remove access that still flows from `PUBLIC`, and a grant made by another grantor survives until that grantor revokes it:

<SqlLogicTest id="operate/security/privileges/example_007" />

<DocCallout type="tip">

If a role still has access after a `REVOKE`, check where it flows from: a `PUBLIC` grant, a group membership, or a grant made by a different grantor. `has_table_privilege` reflects the combined result of all of them.

</DocCallout>

### Dependent grants: RESTRICT and CASCADE

When a privilege was passed on via `WITH GRANT OPTION`, those onward grants depend on it. By default (`RESTRICT`) `REVOKE` refuses while dependents exist:

<SqlLogicTest id="operate/security/privileges_advanced/example_003" />

`CASCADE` revokes the privilege and every grant that depended on it, in one step:

<SqlLogicTest id="operate/security/privileges_advanced/example_004" />

## Ownership

Ownership can be transferred with `ALTER ... OWNER TO`. The new owner immediately holds every privilege on the object, including the right to drop it:

<SqlLogicTest id="operate/security/privileges/example_008" />

The new owner takes the previous owner's place in the object's access-control list and in those of its columns. Grants the previous owner made stay in place, recorded as granted by the new owner, and the new owner may revoke them.

The owner of a schema may also drop any object in it, such as a table, a function, a job or a text search dictionary, whoever owns the object. Changing the object with `ALTER` or `COMMENT ON` still needs its owner.

`OWNER TO` works on tables, views, sequences, schemas, types, functions and procedures (`ALTER FUNCTION`, `ALTER PROCEDURE` or `ALTER ROUTINE`), databases, text search dictionaries, subscriptions, jobs and foreign servers. A role that is not a superuser must own the object and be able to `SET ROLE` to the new owner. The new owner of an object in a schema needs `CREATE` on that schema, and changing the owner of a schema or a subscription needs `CREATE` on the database. Changing the owner of a database needs the `CREATEDB` attribute. [`REASSIGN OWNED BY`](./roles.md#dropping-roles) transfers every object a role owns at once.

## What other roles can see

Listings and error messages show a role only the objects it may use:

- The `pg_catalog` tables and views such as `pg_class`, `pg_namespace`, `pg_proc`, `pg_type`, `pg_attribute`, `pg_tables` and `pg_shdepend`, `sdb_jobs()`, `sdb_job_runs()` and `es_cat_indices()` list a table or view only to a role that owns it or holds a privilege on it or on one of its columns, a schema only to a role with `USAGE` or `CREATE` on it, a sequence only to a role with a privilege on it, a function or type only to a role that may use it, a trigger only with its table, a foreign server only to its owner or a role with `USAGE` on it, a subscription only to its owner, a database only to a role with `CONNECT` on it, and a job and its runs only to its owner. Nothing inside a schema the role cannot see is listed.
- Naming an object the role cannot see works as naming one that does not exist, and so does naming any object of a database the role has no `CONNECT` on, whatever it holds on the object: `SELECT * FROM t`, `DROP TABLE t`, `ALTER TABLE t ...`, `COMMENT ON TABLE t`, `GRANT ... ON t`, `nextval('s')`, the `regclass`, `regproc` and `regtype` casts, `to_regclass()`, the name forms of the `has_*_privilege` functions and `USE` report that it does not exist, `IF EXISTS` skips it silently, an unqualified name resolves to the next schema on the search path, and connecting to a database the role has no `CONNECT` on reports that the database does not exist. Built-in functions are the exception: calling one the role may not execute reports `permission denied`, since they are documented.
- Functions that take an object's oid answer for an object the role cannot see as for one that does not exist: casting the oid to `regclass`, `regprocedure`, `regtype` or `regnamespace` prints the number, and `pg_get_viewdef`, `pg_get_functiondef`, `pg_get_triggerdef`, `pg_describe_object`, `obj_description`, `pg_get_acl`, `pg_table_size`, `pg_sequence_last_value` and the `has_*_privilege` functions return `NULL`.
- When objects the role cannot see depend on one it drops or renames, the error and the `drop cascades to` notice count them as other objects instead of naming them, for example `1 other object depends on table t`.
- Objects of a database the role has no `CONNECT` on and of a foreign server it has no `USAGE` on are left out. What the session attached with [`ATTACH`](../../reference/sql/statements/attach.md) counts as a server.
- A foreign server's options, which can hold its password, are shown only to superusers: `pg_foreign_server` is superuser-only, and `information_schema.foreign_server_options` shows other roles the option names without their values.
- A `Did you mean` suggestion after a mistyped name names only objects the role could see in those listings, and after a mistyped parameter only parameters `sdb_settings()` lists to the role.
- An error about a column of a table or view the role cannot see reports that the table or view does not exist, so errors never list its columns.
- `DESCRIBE` needs the privileges its query needs to run: `DESCRIBE t` needs `SELECT` on every column of `t`, as `SELECT * FROM t` does.
- A primary key, unique or foreign key violation names the offending key only to a role that may read every key column of the violated constraint in the table the statement writes; any other role gets the same error without the key, for example `PRIMARY KEY or UNIQUE constraint violation: duplicate key`. A violation found at `COMMIT` is judged for the role that wrote the rows, not the role that commits; when several roles wrote the table in that transaction, the key is named only if `PUBLIC` may read it.
- A database-wide `VACUUM` warns only about the tables the role can see when it skips them.

## Predefined roles

Every cluster has the predefined roles of PostgreSQL. A superuser, or a role with the `ADMIN` option on one of them, grants them like any other role, `GRANT pg_read_all_data TO analyst`, and a member that inherits from them gains:

| Role | Grants |
|---|---|
| `pg_read_all_data` | `SELECT` on every table, view and sequence and `USAGE` on every schema, as if granted on each. |
| `pg_write_all_data` | `INSERT`, `UPDATE` and `DELETE` on every table, view and sequence and `USAGE` on every schema. |
| `pg_maintain` | `MAINTAIN` on every table, so `VACUUM` and `ANALYZE` process it. |
| `pg_read_all_settings` | Reading with `SHOW` and `current_setting` the [parameters](../../reference/settings.md#who-may-change-and-read-settings) that other roles may not read, such as `temp_directory`. The parameters that hold credentials or authentication rules stay readable by superusers only. |
| `pg_read_all_stats` | The queries and details, in `pg_stat_activity`, `pg_stat_get_activity()` and `sdb_progress`, of the sessions of roles that are not superusers in the databases the role has `CONNECT` on, and `pg_database_size` and `pg_tablespace_size` on every database and tablespace. |
| `pg_monitor` | Membership in `pg_read_all_settings`, `pg_read_all_stats` and `pg_stat_scan_tables`. |
| `pg_signal_backend` | `pg_cancel_backend` and `pg_terminate_backend` on the sessions of roles that are not superusers. |
| `pg_checkpoint` | [`CHECKPOINT`](../../reference/sql/statements/checkpoint.md) and `FORCE CHECKPOINT`. |
| `pg_create_subscription` | `CREATE SUBSCRIPTION`, together with `CREATE` on the database. |
| `pg_read_server_files` | Reading [server files and URLs](#server-files-and-urls). |
| `pg_write_server_files` | Writing [server files and URLs](#server-files-and-urls). |
| `pg_database_owner` | Its only member is the owner of the database the session is connected to, and for an object in another database the owner of that database: privileges granted to it apply to that owner, and no role can be granted it or be granted to it. It owns the `public` schema a database is created with, so the database's owner may create objects in it; other roles get `USAGE` on it only. After `SET ROLE pg_database_owner` a session has the rights of the role in the database it is connected to, and in other databases only what `PUBLIC` has. It can own what is inside a database, not a database, a server, a tablespace or a secret. |

`pg_execute_server_program`, `pg_stat_scan_tables`, `pg_use_reserved_connections` and `pg_signal_autovacuum_worker` exist for compatibility and grant nothing. A predefined role cannot be dropped or altered, and no other role name may start with `pg_`.

## Server files and URLs

Reading server files and URLs requires a superuser or a member of `pg_read_server_files`, and writing them a superuser or a member of `pg_write_server_files`. For the URLs in the scope of a persistent secret, [`USAGE` on the secret](../../data/object-storage/credentials.md#grant-usage) is enough:

- `COPY ... FROM` a file reads it and `COPY ... TO` a file writes it; `COPY ... FROM STDIN` and `COPY ... TO STDOUT` work for everyone.
- Every function that reads files or URLs reads them, such as `read_csv`, `read_parquet`, `read_json`, `read_text`, `read_blob` and `glob`.
- The `stopwords_path` and `model_location` options of a [text search dictionary](../../reference/sql/statements/create-text-search-dictionary/index.md) and the `passfile`, `service`, `sslcert`, `sslkey`, `sslrootcert`, `sslcrl` and `sslcrldir` options of a subscription's connection string read server files.

The `save_location` of `enable_profiling` sets the `profiling_output` parameter, which only superusers may change.

A function reads with the [secrets](../../data/object-storage/credentials.md#who-uses-secrets) of the Secrets Manager for a superuser, and for another role with those it has `USAGE` on.

## Superuser-only operations

These require a superuser, whatever privileges a role holds:

- `ATTACH`, `DETACH`, `COPY FROM DATABASE`, `EXPORT DATABASE`, `CREATE SECRET`, `DROP SECRET`, and the pragma `add_parquet_key`. `CHECKPOINT`, `FORCE CHECKPOINT` and the functions `checkpoint` and `force_checkpoint` also run for members of `pg_checkpoint`.
- The functions `enable_logging`, `disable_logging`, `truncate_sdb_logs`, `sdb_logs`, `sdb_log_contexts`, `sdb_secrets`, `which_secret`, `sdb_databases`, `sdb_temporary_files`, `sdb_external_file_cache`, `sdb_loaded_drivers`, `sdb_load_adbc_driver`, `pragma_storage_info`, `pragma_database_size`, `json_serialize_plan`, `dbgen`, `dsdgen`, `iceberg_load_table_response`, and the database connector functions that take a connection or run SQL on another server (`postgres_query`, `postgres_execute`, `postgres_scan`, `clickhouse_query`, `clickhouse_execute`, `clickhouse_scan`, `adbc_query`, `adbc_execute` and `adbc_scan`), together with the `sdb_*` names of these functions. The check is made against the role running the query, also when the function is called inside a view.
- The functions that list catalog objects, such as `sdb_tables()`, `sdb_columns()` and `sdb_schemas()`, and the statements that read them: `SHOW TABLES`, `SHOW SCHEMAS` and `SHOW DATABASES`. Other roles find the objects they may see in `pg_catalog` and [`information_schema`](../../reference/system-catalogs/information-schema.md).
- Using an AI secret other than the server-wide default named by `sdb_ai_text_default_secret`, `sdb_ai_embedding_default_secret` or `sdb_ai_system_one_default_secret`.

A built-in function that only superusers, or the members of a predefined role, may call shows `{postgres=X/postgres}` in `pg_proc.proacl`, and `has_function_privilege` is true exactly for the roles that may call it.

A view reads files and URLs with its owner's authority, as it reads tables: a role with `SELECT` on a view reads the files the view reads when the view's owner may read them, also when it searches an [index of the view](../../search/views.md#materializing-real-columns), and a view created `WITH (security_invoker = true)` reads them with the authority of the role running the query. Reading the tables of a [foreign server](../../reference/sql/statements/create-server.md#privileges) needs only `USAGE` on the server.

The functions a view calls are checked and run for the role running the query, not for the view's owner: that role needs `EXECUTE` on them, and an SQL function reads tables with its privileges unless the function is [`SECURITY DEFINER`](../../reference/sql/statements/create-macro.md#sql-functions).

The tables `dbgen` creates are owned by the superuser who calls it, like any other table. What a superuser attaches with `ATTACH` exists only in that session, and after `SET ROLE` to a role without its rights it does not exist there either.

## Notes

- Granting a privilege requires owning the object or holding it `WITH GRANT OPTION`.
- Superusers bypass all privilege checks.
- `ALTER DEFAULT PRIVILEGES` sets the privileges that tables, sequences, functions and types created afterwards receive, in every schema or only `IN SCHEMA` one, for the objects of the current role or `FOR ROLE` another. The database-wide setting replaces the built-in defaults, so `ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC` creates functions and procedures that only their owner may run; a schema's setting only adds privileges to the database-wide ones and cannot take any away. An object created in another database by a qualified name, such as `CREATE SCHEMA other_db.s`, gets the default privileges of the database it is created in.

## See also

- [GRANT](../../reference/sql/statements/grant.md) — full syntax, including the membership form
- [REVOKE](../../reference/sql/statements/revoke.md) — removing privileges
- [Database roles](./roles.md) — the identities privileges are granted to
