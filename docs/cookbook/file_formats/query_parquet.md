---
redirect_from:
- /docs/guides/file_formats/query_parquet
- /docs/guides/import/query_parquet
- /docs/preview/guides/file_formats/query_parquet
- /docs/stable/guides/file_formats/query_parquet
title: "Querying Parquet Files: SELECT from read_parquet"
sidebar_label: Querying Parquet Files
description: "Run SQL directly on a Parquet file in SereneDB: call read_parquet in the FROM clause of a SELECT and query the file without loading it into a table."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

To run a query directly on a Parquet file, use the `read_parquet` function in the `FROM` clause of a query.

<SqlLogicTest id="cookbook/file_formats/query_parquet/example_001" />

The Parquet file will be processed in parallel. Filters will be automatically pushed down into the Parquet scan, and only the relevant columns will be read automatically.
