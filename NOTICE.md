## SereneDB

Copyright 2025, SereneDB GmbH

Licensed under the [Apache 2.0 license](http://www.apache.org/licenses/LICENSE-2.0).

This project includes the software components developed under the [Apache 2.0 license](http://www.apache.org/licenses/LICENSE-2.0):

#### IResearch

[IResearch](iresearch) has been archived and is no longer actively maintained in its [original repository](https://github.com/iresearch-toolkit/iresearch). This project continues the development of IResearch with ongoing modifications, improvements, and maintenance.

The original work is licensed under the Apache 2.0 license.

Modifications and new code added are licensed under corresponding [license](LICENSE).

#### DuckDB

This project includes [DuckDB](https://github.com/duckdb/duckdb) and DuckDB extensions in [iresearch](iresearch) and continues their development with ongoing modifications, improvements, and maintenance.

The original work is licensed under the MIT license: [DuckDB's](iresearch/LICENSE.duckdb), and each extension's in its directory.

Modifications and new code added are licensed under corresponding [license](LICENSE).

#### GNU C Library (glibc)

Release binaries are statically linked against [glibc](https://www.gnu.org/software/libc/), which is licensed under the [LGPL-2.1](https://www.gnu.org/licenses/old-licenses/lgpl-2.1.html). License files from glibc are included in the distribution under `glibc/`.

#### PDF dependencies

The PDF reader uses [PoDoFo](https://github.com/serenedb/podofo) under MPL-2.0 and [FreeType](https://github.com/serenedb/freetype) under the FreeType License. Binary distributions include their licenses, bundled component notices, and source references under `pdf/` in the installed documentation directory.

Portions of this software are copyright (C) 1996-2025 The FreeType Project (https://freetype.org). All rights reserved. This software is based in part on the work of the FreeType Team.

#### ArangoDB

Some code is based on [ArangoDB](https://github.com/arangodb/arangodb), specifically incorporating code from [commit](https://github.com/arangodb/arangodb/commit/bdac13f0edef5ff69d7d9ae5758a30072bd6d312).

The original work is licensed under the Apache 2.0 license.

Modifications and new code added are licensed under corresponding [license](LICENSE).

#### TPC-H dbgen and TPC-DS dsdgen

THE TPC SOFTWARE IS AVAILABLE WITHOUT CHARGE FROM TPC.

The `tpch` and `tpcds` extensions include the data generators of the TPC-H and TPC-DS benchmark kits, owned by the Transaction Processing Performance Council and licensed under its [End User License Agreement](iresearch/tpch/dbgen/LICENSE), which `sdb_licenses` returns with them.

#### DuckDB documentation

Parts of the documentation in [docs](docs) are adapted from the [DuckDB documentation](https://github.com/duckdb/duckdb-web), Copyright 2018-2025 Stichting DuckDB Foundation, licensed under the [MIT License](https://github.com/duckdb/duckdb-web/blob/main/LICENSE).
