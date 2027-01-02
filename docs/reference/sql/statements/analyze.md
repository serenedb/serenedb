---
redirect_from:
    - /docs/sql/statements/analyze
title: "ANALYZE: table statistics in SereneDB"
sidebar_label: ANALYZE
description: "ANALYZE in SereneDB: table statistics follow the rows as they are written, so ANALYZE is accepted for PostgreSQL compatibility and does no work."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The statistics of SereneDB tables and their indexes follow their rows as they are written and compacted, so the `ANALYZE` statement does no work and is accepted for PostgreSQL compatibility.

## Usage

`ANALYZE`, with or without a list of tables, is accepted and does no work:

<SqlLogicTest id="reference/sql/statements/analyze/example_001" />

A view or an index is left out with the warning `skipping "<name>" --- cannot analyze non-tables or special system tables`. `ANALYZE` can run inside a transaction block, unlike [`VACUUM`](./vacuum.md).

## Privileges

Analyzing a table needs the `MAINTAIN` privilege on it, or ownership of it or of its database; reading the table is not required. For a table the role may not maintain, `ANALYZE` emits the warning `permission denied to analyze "<table>", skipping it` and changes nothing. `VACUUM` follows the same rule.
