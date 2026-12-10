---
title: "Writing JSON: export to a JSON file with COPY"
sidebar_label: Writing JSON
description: "Write rows from SereneDB to a JSON file with COPY: each row of a table or query result becomes one JSON object on its own line of the file."
sidebar_position: 3
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The contents of tables or the result of queries can be written directly to a JSON file using the `COPY` statement.
For example:

<SqlLogicTest id="data_import_and_export/json/writing_json/example_001" />

This writes `cities.json` with one JSON object per line. Reading the file back shows its contents:

<SqlLogicTest id="data_import_and_export/json/writing_json/example_002" />

See the [`COPY` statement](../../sql/statements/copy/index.md#copy--to) for more information.
