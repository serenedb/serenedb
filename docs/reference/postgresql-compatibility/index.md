---
redirect_from:
    - /docs/compatibility
title: Compatibility
description: "Overview of SereneDB's PostgreSQL compatibility: the wire protocol, the SQL dialect and the pg_catalog system tables, with links to the details."
sidebar_position: 6
split: page
---

# Compatibility

SereneDB uses PostgreSQL's SQL parser and speaks the PostgreSQL wire protocol (version 3.0). Most PostgreSQL clients, drivers and tools connect without any code changes. The SQL dialect covers the majority of day-to-day PostgreSQL syntax — data types, DML, DDL, transactions and functions.

That said, SereneDB is a different engine built from scratch. Some PostgreSQL features behave differently, and some are not implemented.

## PostgreSQL Compatibility

See [PostgreSQL Compatibility](./sql.md) for a detailed breakdown of supported statements and functions, together with the [behavioral differences](./sql.md#behavioral-differences-from-postgresql) where SereneDB intentionally diverges from PostgreSQL, and [Data Type Compatibility](./data-types.md) for every PostgreSQL type.

A file that cannot be opened, read or written, whether by `COPY`, a file reader such as `read_csv`, `ATTACH` or a search index, fails with the SQLSTATE PostgreSQL gives the operating system's error: `58P01` (`undefined_file`) when the file or its directory does not exist, as when no file matches a path that `COPY ... FROM` or a file reader reads (SereneDB reads such a path as a file pattern), `42501` (`insufficient_privilege`) when permission is denied and `53100` (`disk_full`) when the disk is full. Any other I/O failure fails with `58030` (`io_error`). A file in object storage or on an HTTP server fails with the code of the status the server answers: `58P01` for `404 Not Found`, `42501` for `403 Forbidden`.

Every error carries the SQLSTATE PostgreSQL reports for the same situation, and an error PostgreSQL has no counterpart for carries the closest class, so a client handles errors by code as it would with PostgreSQL. An error with SQLSTATE `XX000` (`internal_error`) is a bug in SereneDB: report it at https://github.com/serenedb/serenedb/issues with the statement that caused it. [Error codes](../error-codes.md) lists the SQLSTATE codes SereneDB returns and the errors that get another code than in PostgreSQL.

Errors carry the fields PostgreSQL sends besides the code. Most errors about a part of the statement, such as an unknown column, table or function, a malformed literal or a misplaced clause, carry the position of that part, which `psql` shows as the `LINE` and `^` lines. A constraint violation names its schema, table, column and constraint, and an error raised by a statement of a job's body names the job and the statement in its `CONTEXT`. `IF EXISTS` and `IF NOT EXISTS` that skip an object send PostgreSQL's notice, and [`client_min_messages`](../settings.md#session-and-postgresql-compatibility) filters notices and warnings as in PostgreSQL.

## SQL Dialect

Beyond core compatibility, SereneDB's dialect adds a few deliberate behaviors and extensions:

- [SQL Extensions](./serenedb-extensions.md) — dialect extensions such as `GROUP BY ALL`, `CREATE OR REPLACE TABLE` and `SELECT * EXCLUDE`.
- [Identifiers and Keywords](../sql/identifiers-and-keywords.md) — quoting, case sensitivity and reserved keywords.
- [Order Preservation](./behavior-differences.md) — when and how insertion order is preserved.
- [SQL Quirks](./behavior-differences.md) — idiosyncrasies worth knowing about.

## System Tables

SereneDB provides the `pg_catalog` schema with PostgreSQL-compatible system tables. These are used by clients and tools for schema introspection — listing tables, columns, types and other metadata. See [System Table Compatibility](../system-catalogs/pg-catalog.md) for the full matrix.
