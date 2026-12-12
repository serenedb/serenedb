---
redirect_from:
    - /docs/cookbook/search/wildcard-search
title: Wildcard Search
description: "Wildcard search in SQL with ts_like: prefix, suffix and infix matching with % and _ patterns on keyword and full-text columns."
sidebar_position: 4
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Wildcard Search

Search for partial matches using pattern wildcards. Useful when you need prefix, infix, suffix, or complex pattern matching on indexed terms.

See [Setup](../index.md#setup) for the shared dataset used in all examples.

## Wildcard characters

| Character | Meaning |
|---|---|
| `_` | Match any single character |
| `%` | Match zero or more characters |
| `\_` | Literal underscore |
| `\%` | Literal percent sign |

## Prefix matching

Find genres starting with `'sci'`:

<SqlLogicTest id="search/recipes/matching/wildcards/example_001" />

## Suffix matching

Find genres ending with `'dy'`:

<SqlLogicTest id="search/recipes/matching/wildcards/example_002" />

## Infix matching

Find genres containing `'vent'`:

<SqlLogicTest id="search/recipes/matching/wildcards/example_003" />

## Single character wildcard

Match genres with exactly one character between `'co'` and `'edy'`:

<SqlLogicTest id="search/recipes/matching/wildcards/example_004" />

## Complex patterns

Combine wildcards for more specific matching. Find words matching `'h_____'` (h + exactly 5 characters):

<SqlLogicTest id="search/recipes/matching/wildcards/example_005" />

## Wildcard on text fields

Search for tokens matching a pattern within full-text columns:

<SqlLogicTest id="search/recipes/matching/wildcards/example_006" />

## Combine with other search functions

<SqlLogicTest id="search/recipes/matching/wildcards/example_007" />

## See also

- [Exact Value Matching](./exact-values.md) — exact term matching with the `@@` operator
- [Phrase and Proximity Search](./phrases-and-proximity.md) — ordered token matching
