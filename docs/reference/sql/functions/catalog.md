---
redirect_from:
    - /docs/sql/functions/catalog
title: Catalog Functions
description: "Get the name of the current database and schema, or list the schemas in the search path, with current_catalog, current_schema and current_schemas."
split: headings
sidebar_position: 21
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Several functions are provided to inspect the catalogs and schemas that are configured in the database.

The following catalog functions are available:

| Function | Description |
| :------- | :---------- |
| [`current_catalog()`](#current_catalog) | Returns the name of the currently active catalog. |
| [`current_schema()`](#current_schema) | Returns the name of the currently active schema. |
| [`current_schemas(include_implicit)`](#current_schemasinclude_implicit) | Returns the list of schemas in the search path. Pass `true` to include implicit schemas. |

#### `current_catalog()`

Returns the name of the currently active catalog, which is the database the session is connected to.

<SqlLogicTest id="reference/sql/functions/catalog/example_004" />

#### `current_schema()`

Returns the name of the currently active schema, or `NULL` when the `search_path` is empty.

<SqlLogicTest id="reference/sql/functions/catalog/example_001" />

#### `current_schemas(include_implicit)`

Returns the list of schemas in the search path. Pass `true` to include implicit schemas such as `pg_catalog`.

<SqlLogicTest id="reference/sql/functions/catalog/example_002" />

<SqlLogicTest id="reference/sql/functions/catalog/example_003" />
