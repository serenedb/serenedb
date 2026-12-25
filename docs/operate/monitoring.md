---
redirect_from:
- /docs/cookbook/meta/environment
- /docs/guides/meta/duckdb_environment
- /docs/preview/guides/meta/duckdb_environment
- /docs/stable/guides/meta/duckdb_environment
- /docs/cookbook/meta/duckdb_environment
title: "Check SereneDB version, build and platform"
sidebar_label: SereneDB Environment
description: "Check the SereneDB version, build and platform from SQL. List the server flags and licenses, and query catalog metadata with the sdb_ table functions."
split: page
sidebar_position: 9
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB provides a number of functions and `PRAGMA` options to retrieve information on the running SereneDB instance and its environment.

## Version

The `version()` function returns the version number of SereneDB. [Check the version](../resources/releases/versioning.md#check-the-version) shows the other ways to see it, from SQL and from the command line.

<SqlLogicTest id="operate/monitoring/example_001" />

Using a `PRAGMA`:

<SqlLogicTest id="operate/monitoring/example_002" />

## Build

`serenedb --version` prints the release and the commit the binary was built from, such as `serenedb (SereneDB) 26.12.0 (3f9c2a7d41b0e8c56d2f1a9b7e4c3d2a1f0e9b8c)`; `serened --version` prints the same line naming `serened`. The commit ends in `-dirty` when the source the binary was built from differed from it.

The `pg_config` view, which superusers can read, lists the same and how the server was built: the compilers, their flags and the CMake options of the build. The [system table compatibility](../reference/system-catalogs/pg-catalog.md) page lists its rows.

<SqlLogicTest id="operate/monitoring/example_005" />

## Server Flags

The `sdb_flags` table lists the command-line flags of the server, those `serenedb server --help` prints, in the columns of `pg_settings`: `setting` is the value the server runs with, `boot_val` the default, and `context` is always `postmaster`, since a flag changes only when the server restarts. SQL settings, the ones `SET` changes, are in `pg_settings` and `sdb_settings()`.

## Platform

The platform information consists of the operating system, system architecture, and, optionally, the compiler.
To retrieve the platform, use the following `PRAGMA`:

<SqlLogicTest id="operate/monitoring/example_003" />

The platform string combines the operating system and architecture: `linux_amd64` on x86-64 machines and `linux_arm64` on ARM64 machines.

## Licenses and Contributors

The `sdb_licenses` table lists SereneDB and the third-party libraries the server was built with: each one's name, its license as an SPDX expression, its home page, and one row per license file with the file's path in the SereneDB source tree and its text. A library without a license file has the license `NOASSERTION` and no file or text.

<SqlLogicTest id="operate/monitoring/example_006" />

The `sdb_contributors` table lists the names of the people who wrote SereneDB's commits.

<SqlLogicTest id="operate/monitoring/example_007" />

## Meta Table Functions

SereneDB has the following built-in table functions to obtain metadata about available catalog objects:

* [`sdb_columns()`](../reference/system-catalogs/sdb-functions.md#sdb_columns): columns
* [`sdb_constraints()`](../reference/system-catalogs/sdb-functions.md#sdb_constraints): constraints
* [`sdb_databases()`](../reference/system-catalogs/sdb-functions.md#sdb_databases): lists the databases that are accessible from within the current SereneDB process
* [`sdb_functions()`](../reference/system-catalogs/sdb-functions.md#sdb_functions): functions
* [`sdb_indexes()`](../reference/system-catalogs/sdb-functions.md#sdb_indexes): secondary indexes
* [`sdb_keywords()`](../reference/system-catalogs/sdb-functions.md#sdb_keywords): SereneDB's keywords and reserved words
* [`sdb_optimizers()`](../reference/system-catalogs/sdb-functions.md#sdb_optimizers): the available optimization rules in the SereneDB instance
* [`sdb_schemas()`](../reference/system-catalogs/sdb-functions.md#sdb_schemas): schemas
* [`sdb_sequences()`](../reference/system-catalogs/sdb-functions.md#sdb_sequences): sequences
* [`sdb_settings()`](../reference/system-catalogs/sdb-functions.md#sdb_settings): settings
* [`sdb_tables()`](../reference/system-catalogs/sdb-functions.md#sdb_tables): base tables
* [`sdb_temporary_files()`](../reference/system-catalogs/sdb-functions.md#sdb_temporary_files): the temporary files SereneDB has written to disk, to offload data from memory
* [`sdb_types()`](../reference/system-catalogs/sdb-functions.md#sdb_types): data types
* [`sdb_views()`](../reference/system-catalogs/sdb-functions.md#sdb_views): views
