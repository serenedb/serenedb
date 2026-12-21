---
redirect_from:
    - /docs/cookbook/search/one-search-box
title: One Search Box
description: "Search every column of a table from one search box: index a generated column built with concat_ws, rank matches with BM25 and boost the name field."
sidebar_position: 11
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# One Search Box

A single input that searches everything is the most common search UI there is, and it does not need one `@@` predicate per column. Declare a catch-all column as `GENERATED ALWAYS AS (concat_ws(...)) STORED`, index it, and point the search box at that one field. The table keeps the column in sync on every write, so the index never drifts from the source columns — unlike a concatenation you materialize by hand at load time.

`concat_ws` skips NULLs, so optional columns cost nothing to include.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="search/recipes/matching/one-search-box/setup" />

</details>

## Search everything with one predicate

A bare multi-token string matches any of its tokens (`OR` semantics) and [BM25](../../../reference/sql/functions/search/scoring.md) sums the per-term contributions, so rows matching more of the query rank first: the machine that matches both `wouter` and `fendt` beats the rows matching one term each.

<SqlLogicTest id="search/recipes/matching/one-search-box/example_001" />

## Keep a boosted field for precision

Index an important column separately alongside the catch-all and [boost](../ranking/relevance-tuning.md) it, so matches on the record's own name outrank matches buried in the long field.

<SqlLogicTest id="search/recipes/matching/one-search-box/example_002" />

## Updates stay searchable

Because the catch-all is a stored generated column, an `UPDATE` to any source column recomputes it and the index follows — no reindex step, no drift.

<SqlLogicTest id="search/recipes/matching/one-search-box/example_003" />

## Related

- [Computed Values](../indexing/computed-values.md) — expression indexes and generated columns in general.
- [Boosting](../ranking/relevance-tuning.md) — weighting one field over another.
- [Ranking](../../bm25-vs-tf-idf.md) — scoring and ordering the merged result.
