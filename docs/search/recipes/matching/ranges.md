---
redirect_from:
    - /docs/cookbook/search/range-queries
title: Range Queries
description: "Range queries over indexed string terms in SQL: filter by lexicographic order with ts_gt, ts_le and ts_ge, and exclude a range with NOT."
sidebar_position: 2
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Range Queries

Match terms that are above, below, or between reference values using lexicographic comparison. Useful for filtering categories, tags, or any indexed string values by order.

See [Setup](../index.md#setup) for the shared dataset used in all examples.

## Greater than

Find genres that come after `'drama'` lexicographically:

<SqlLogicTest id="search/recipes/matching/ranges/example_001" />

## Less than or equal

Find genres up to and including `'comedy'`:

<SqlLogicTest id="search/recipes/matching/ranges/example_002" />

## Combining range conditions

Use `AND` to define a range:

<SqlLogicTest id="search/recipes/matching/ranges/example_003" />

## Negation with range

Find everything outside a range:

<SqlLogicTest id="search/recipes/matching/ranges/example_004" />

## Combine with phrase search

Range query on genre plus full-text search on description:

<SqlLogicTest id="search/recipes/matching/ranges/example_005" />

## See also

- [Exact Value Matching](./exact-values.md) — equality and IN queries
- [Wildcard Search](./wildcards.md) — pattern matching
