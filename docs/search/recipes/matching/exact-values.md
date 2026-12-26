---
redirect_from:
    - /docs/cookbook/search/exact-value-matching
title: Exact Value Matching
description: "Exact match search in SQL: find a term with the @@ operator, match any of several values with ts_any and exclude values with NOT."
sidebar_position: 1
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Exact Value Matching

Match precise token values in indexed columns. This is the simplest form of search — find documents that contain an exact term.

See [Setup](../index.md#setup) for the shared dataset used in all examples.

## Match a single value

Match a single exact token with the `@@` operator and a bare term:

<SqlLogicTest id="search/recipes/matching/exact-values/example_001" />

## Match multiple alternatives

Use `ts_any` to match any of several values — more efficient than chaining `OR`:

<SqlLogicTest id="search/recipes/matching/exact-values/example_002" />

## Negation

Combine `NOT` with term operations to exclude matches:

<SqlLogicTest id="search/recipes/matching/exact-values/example_003" />

## Combine with phrase search

Search for an exact genre and a phrase in the description:

<SqlLogicTest id="search/recipes/matching/exact-values/example_004" />

## Combine with analytics

Search and aggregate in the same query:

<SqlLogicTest id="search/recipes/matching/exact-values/example_005" />

## See also

- [Range Queries](./ranges.md) — compare terms with `>`, `<`, `>=`, `<=`
- [Inverted index query functions](../../../reference/sql/statements/create-index.md) — `@@`, `ts_any` and more
