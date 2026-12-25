---
redirect_from:
    - /docs/compatibility/system-table-compatibility
title: "pg_catalog: supported PostgreSQL system tables"
sidebar_label: pg_catalog
description: "See which PostgreSQL system tables and views SereneDB supports in pg_catalog and information_schema, and which ones are empty stubs."
split: headings
sidebar_position: 1
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

# System Table Compatibility

Besides compatibility with the PostgreSQL SQL dialect and protocol, SereneDB also supports a large part of the PostgreSQL system table catalog in the pg_catalog schema. These system tables contain information about the system state in the form of metadata. This metadata is often used by external tools and clients to interact with the database system for introspection and reflection, e.g., to show which tables exist.

This page provides an overview of the supported system tables and views.

- <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> Supported
- <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> Stubbed for compatibility: These do not contain actual content and exist solely for compatibility purposes, as SereneDB does not share PostgreSQL's codebase or internal architecture
- 🔴 Not supported

## System Tables

System tables provide a raw view into the state of the database system. In contrast to PostgreSQL, system tables in SereneDB are read-only, and can only be indirectly influenced through DDL statements: `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE` and `COPY ... FROM` on a system table, in `pg_catalog` or `information_schema`, fail with `permission denied: "<table>" is a system catalog`, the error PostgreSQL raises for what it refuses on its catalogs. No object can be created inside `pg_catalog` or `information_schema`, not even by a superuser: `CREATE TABLE`, `CREATE VIEW`, `CREATE FUNCTION`, `CREATE TYPE`, `CREATE INDEX` and the other `CREATE` statements fail there with `permission denied to create`.

System tables often contain many low-level details. For more accessible and friendly access to the same information, consider using the built-in system views, or the SQL-standard information schema.

Built-in objects carry PostgreSQL's object identifiers: `'pg_class'::regclass` is `1259`, `'int4'::regtype` is `23`, and `pg_type.typinput` names the same `pg_proc` rows as in PostgreSQL. A built-in function PostgreSQL also has, with the same argument types, has PostgreSQL's OID. These OIDs are the same in every SereneDB release. The system views, `information_schema` and its objects are numbered from `12000` in the order PostgreSQL 18.6 creates them (`'pg_roles'::regclass` is `12000`, `'information_schema'::regnamespace` is `12240`), which need not match the OIDs a PostgreSQL server gives them. The other built-in functions and collations get OIDs that are the same in every database of a SereneDB release and can change between releases. Built-in objects only have OIDs below `262144`, and objects you create get OIDs from `262144` up. Queries that look objects up by `oid`, by name, by name within a schema or by the relation they belong to, such as `pg_class WHERE oid = ...`, `pg_class WHERE relname = ... AND relnamespace = ...` or `pg_attribute WHERE attrelid = ...`, read only the matching objects, so their cost does not grow with the number of tables. The same holds when the key comes from a join, as in `pg_attribute JOIN pg_class ON attrelid = pg_class.oid WHERE relname = ...`. Filters on the schema and on the object kind, such as `relnamespace = ...`, `relkind IN ('r', 'v')` or `prokind = 'a'`, combine with each other and with these lookups: `pg_class WHERE relnamespace = ... AND relkind = 'r'` reads only that schema's tables. Rows are produced as the query consumes them, so a `LIMIT` stops the scan early.

| Feature                     | Support State | Details |
|-----------------------------|---------------|---------|
| pg_aggregate                | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about aggregate functions. |
| pg_am                       | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about access methods: `heap` and `iresearch` for tables, `inverted` for indexes. User tables use `iresearch`, the system catalogs `heap`, and every index `inverted`. |
| pg_amop                     | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about operators associated with access methods. |
| pg_amproc                   | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about support procedures associated with access methods. |
| pg_attrdef                  | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores column default values. |
| pg_attribute                | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about the columns of tables, views, indexes and composite types. |
| pg_authid                   | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about database roles. |
| pg_auth_members             | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Tracks role memberships. |
| pg_cast                     | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about type casts. |
| pg_class                    | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about tables, indexes, sequences and other relations. |
| pg_collation                | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Lists PostgreSQL's `default`, `C` and `POSIX` and every [SereneDB collation](../sql/expressions/collations.md): `nocase`, `noaccent` and `nfc` (provider `b`) and the ICU locale collations (provider `i`). SereneDB collations are not deterministic: equal-comparing strings may differ in bytes. |
| pg_constraint               | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about table constraints. |
| pg_conversion               | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about encoding conversions. |
| pg_database                 | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about databases. |
| pg_db_role_setting          | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains per-role configuration settings set with `ALTER ROLE ... SET`. |
| pg_default_acl              | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores default access privileges set with `ALTER DEFAULT PRIVILEGES`. |
| pg_depend                   | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Tracks dependencies between database objects. |
| pg_description              | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores optional descriptions (comments) for database objects. Built-in objects have no rows. |
| pg_enum                     | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about enum types. |
| pg_event_trigger            | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about event triggers. |
| pg_extension                | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about installed extensions. |
| pg_foreign_data_wrapper     | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Lists the foreign-data wrappers [`CREATE SERVER`](../sql/statements/create-server.md) accepts: `clickhouse_fdw`, `iceberg_fdw`, `postgres_fdw` and `serenedb_fdw`. `fdwacl` holds the `GRANT USAGE ON FOREIGN DATA WRAPPER` grants made in the current database, and is NULL for a wrapper that has none. |
| pg_foreign_server           | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about foreign servers created with [`CREATE SERVER`](../sql/statements/create-server.md). **Superuser-only** -- its `srvoptions` carry credentials and are shown unredacted. `srvfdw` names the server's wrapper in `pg_foreign_data_wrapper`. |
| pg_foreign_table            | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about foreign tables. |
| pg_index                    | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about indexes. |
| pg_inherits                 | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Tracks table inheritance hierarchies. |
| pg_init_privs               | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores initial privileges of database objects: the built-in relations of `pg_catalog` and the `pg_catalog` and `public` schemas, with the privileges they start with. |
| pg_language                 | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about procedural languages. |
| pg_largeobject              | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores large object data. |
| pg_largeobject_metadata     | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains metadata for large objects. |
| pg_namespace                | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about schemas. |
| pg_opclass                  | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about operator classes. |
| pg_operator                 | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about operators. |
| pg_opfamily                 | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about operator families. |
| pg_parameter_acl            | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores access privileges for server parameters. |
| pg_partitioned_table        | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about partitioned tables. |
| pg_policy                   | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about row-level security policies. |
| pg_proc                     | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about functions and procedures. |
| pg_publication              | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains all publications created in the database. |
| pg_publication_namespace    | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Maps schemas to publications (many-to-many). |
| pg_publication_rel          | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Maps relations (tables) to publications (many-to-many). |
| pg_range                    | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about range types. SereneDB has no range types. |
| pg_replication_origin       | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | One origin `pg_<subscription oid>` per subscription, see [CREATE SUBSCRIPTION](../sql/statements/create-subscription.md), and the origins made with [`pg_replication_origin_create`](../sql/functions/replication-origin.md). |
| pg_rewrite                  | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores rewrite rules for tables and views. |
| pg_seclabel                 | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores security labels on database objects. |
| pg_sequence                 | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about sequences. |
| pg_shdepend                 | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Records dependencies between database objects and shared objects. |
| pg_shdescription            | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores optional descriptions (comments) for databases and roles. |
| pg_shseclabel               | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores security labels for shared database objects. |
| pg_statistic                | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores planner statistics. |
| pg_statistic_ext            | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores extended statistics definitions. |
| pg_statistic_ext_data       | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains data for extended statistics. |
| pg_subscription             | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores logical replication subscriptions; see [CREATE SUBSCRIPTION](../sql/statements/create-subscription.md). It lists the subscriptions of the current database, where PostgreSQL lists those of every database, and so do `pg_stat_subscription` and `pg_stat_subscription_stats`. As in PostgreSQL, only superusers can read `subconninfo`, so `SELECT *` fails for every other role with `permission denied for table pg_subscription`. |
| pg_subscription_rel         | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Tracks per-relation subscription state: `i` before the initial copy, `r` once replicated, with the copy's LSN. |
| pg_tablespace               | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about tablespaces. |
| pg_transform                | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores transforms between data types and languages. |
| pg_trigger                  | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains information about table triggers. |
| pg_ts_config                | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores text search configurations. |
| pg_ts_config_map            | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Maps text search configurations to dictionaries. |
| pg_ts_dict                  | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Lists text search dictionaries (tokenizers). |
| pg_ts_parser                | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains text search parsers. |
| pg_ts_template              | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores text search templates. |
| pg_type                     | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} />            | Stores information about data types. Lists every built-in PostgreSQL type; [Data Type Compatibility](../postgresql-compatibility/data-types.md) says which of them hold values. |
| pg_user_mapping             | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} />            | Contains user mappings for foreign data access. |

## System Views
System views provide convenient access to system information. System tables often contain numeric identifiers, e.g., for the owner of tables. The views instead use more human-readable symbolic names.

| Feature | Support State | Details |
|--------|---------------|---------|
| pg_available_extensions | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists available extensions. |
| pg_available_extension_versions | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows available versions of extensions. |
| pg_backend_memory_contexts | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays memory contexts of the backend. |
| pg_config | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | How the server was built, readable by superusers as in PostgreSQL: `BINDIR`, `SYSCONFDIR`, `CONFIGURE` (the CMake options of the build), `CC`, `CXX`, `CFLAGS`, `CXXFLAGS`, `LDFLAGS`, `VERSION` (the PostgreSQL version SereneDB reports), `SDB_VERSION` and `SDB_COMMIT` (the commit the server was built from, ending in `-dirty` when the source differed from it). |
| pg_cursors | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists open cursors. |
| pg_file_settings | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Summarizes contents of configuration files. |
| pg_group | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays groups of database users. |
| pg_hba_file_rules | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Summarizes client authentication configuration. |
| pg_ident_file_mappings | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists the user name maps in effect, from `pg_ident.conf` in the server directory or from `SET sdb_ident`. `error` is always `NULL`: a map file with an error is not loaded, and the maps before it stay in effect. |
| pg_indexes | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows information about indexes. |
| pg_locks | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays locks currently held or awaited. |
| pg_matviews | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists materialized views. |
| pg_policies | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays information about policies. |
| pg_prepared_statements | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists the session's prepared statements, from `PREPARE` and from the extended protocol. `generic_plans` counts the executions that ran the statement's existing plan and `custom_plans` those that planned it again, whatever the reason: a plan rebuilt after a change counts as custom, where PostgreSQL counts a rebuilt generic plan as generic, and the first executions run the plan made at `PREPARE`, where PostgreSQL plans the first five with their values. |
| pg_prepared_xacts | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows prepared transactions. |
| pg_publication_tables | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays publications and their associated tables. |
| pg_replication_origin_status | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows each replication origin, of a subscription or made with `pg_replication_origin_create`, with the remote position it has durably applied; `local_lsn` is always `0/0`. |
| pg_replication_slots | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays replication slot information. |
| pg_roles | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists database roles. |
| pg_rules | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows information about rules. |
| pg_seclabels | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays security labels. |
| pg_sequences | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists sequences. |
| pg_settings | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists SereneDB's settings and the [PostgreSQL settings it accepts](../settings.md), each with SereneDB's own value, with PostgreSQL's columns. A lookup by `name` reads only that setting. |
| pg_shadow | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays database users. |
| pg_shmem_allocations | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows shared memory allocations. |
| pg_stat_activity | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows one row per session. `state` (`active`, `idle`, `idle in transaction` or `idle in transaction (aborted)`), `backend_start`, `xact_start`, `query_start` (the last statement's start while idle), `state_change`, `query`, `application_name`, `client_addr` and `client_port` (`-1` on a unix socket) follow PostgreSQL; `client_hostname` is set when a host name rule of the [HBA ruleset](../../operate/security/client-authentication.md#the-hba-ruleset) looked the client up. The wait events, `backend_xid`, `backend_xmin`, `leader_pid` and `query_id` are `NULL`, and `backend_type` is `client backend`. Another role's sessions show only their `pid`, database, user and `application_name`, with `query` `<insufficient privilege>`, unless you are a superuser, a member of that role or a role with the privileges of `pg_read_all_stats`. A superuser's sessions show their details only to superusers. A session in a database you have no `CONNECT` on shows only its `pid` and user, with `query` `<insufficient privilege>`, unless you are a superuser. |
| pg_stat_database | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows one row per database, plus a row with `datid` `0` for shared objects. `numbackends`, `xact_commit`, `xact_rollback`, `sessions` and `session_time` count from the moment the server started; a restart sets them back to `0`. The other counters are always `0` and `stats_reset` is `NULL`. |
| pg_stat_gssapi | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows one row per client connection. SereneDB has no GSSAPI, so `gss_authenticated`, `encrypted` and `credentials_delegated` are `false` and `principal` is `NULL`. |
| pg_stat_ssl | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows one row per client connection: whether it uses TLS and, if so, the protocol version, the cipher and its key bits, and the subject, serial number and issuer of the client certificate. `client_serial` is `text` rather than `numeric`, so a serial number of any length shows whole. |
| pg_stats | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Provides planner statistics. |
| pg_stats_ext | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays extended planner statistics. |
| pg_stats_ext_exprs | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows extended planner statistics for expressions. |
| pg_tables | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists tables. |
| pg_timezone_abbrevs | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists the time zone abbreviations date and time input accepts, with the offset each stands for at the start of the transaction. The abbreviations of the session's own time zone are not added. |
| pg_timezone_names | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists time zone names. |
| pg_user | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Shows database users. |
| pg_user_mappings | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | Displays user mappings. |
| pg_views | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Lists views. |

### SereneDB System Views

SereneDB exposes no system views beyond the PostgreSQL-compatible ones listed above.

## Information Schema

The `information_schema` is a standardized, cross-database schema that allows portable system introspection. For compatibility, SereneDB follows the PostgreSQL Information Schema, which matches the ISO/IEC 9075-11 standard.

<DocCallout type="note">

The information schema views are not included in the default search path, so queries on it need to use the fully qualified
name:

<SqlLogicTest id="reference/system-catalogs/pg-catalog/example_003" />

</DocCallout>

| Table name | Support State | Details |
|-----------|---------------|---------|
| information_schema_catalog_name | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| administrable_role_authorizations | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| applicable_roles | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| attributes | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| character_sets | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| check_constraint_routine_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| check_constraints | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| collations | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| collation_character_set_applicability | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| column_column_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| column_domain_usage | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| column_options | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| column_privileges | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| column_udt_usage | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| columns | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| constraint_column_usage | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| constraint_table_usage | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| data_type_privileges | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| domain_constraints | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| domain_udt_usage | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| domains | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| element_types | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| enabled_roles | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| foreign_data_wrapper_options | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| foreign_data_wrappers | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| foreign_server_options | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | `option_value` is shown only to superusers, since server options carry credentials. |
| foreign_servers | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| foreign_table_options | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| foreign_tables | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| key_column_usage | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| parameters | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| referential_constraints | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| role_column_grants | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| role_routine_grants | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| role_table_grants | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| role_udt_grants | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| role_usage_grants | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| routine_column_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| routine_privileges | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| routine_routine_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| routine_sequence_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| routine_table_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| routines | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| schemata | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| sequences | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| sql_features | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> | SereneDB makes no claims about individual SQL standard features, so the table is empty. |
| sql_implementation_info | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | SereneDB's own values: `DBMS NAME` and `DBMS VERSION` name SereneDB, the default isolation level is `REPEATABLE READ`, and nulls sort at the end. |
| sql_parts | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Every part of the SQL standard is listed as not supported in full. |
| sql_sizing | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> | Names longer than the 63 characters listed are kept in full. |
| table_constraints | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| table_privileges | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| tables | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| transforms | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| triggered_update_columns | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| triggers | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| udt_privileges | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| usage_privileges | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| user_defined_types | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| user_mapping_options | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| user_mappings | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| view_column_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| view_routine_usage | <img src={require("./images/stubbed.jpg").default} alt="Stubbed for compatibility" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| view_table_usage | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
| views | <img src={require("./images/supported.jpg").default} alt="Supported" width="24" height="24" style={{verticalAlign: "middle"}} /> |  |
