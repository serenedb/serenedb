---
redirect_from:
    - /docs/cookbook/search/autocomplete
title: "Autocomplete in SQL: prefix and typo search"
sidebar_label: Autocomplete
description: "Build type-ahead autocomplete in SQL: suggest terms that start with what the user typed, rank them by popularity and tolerate typos."
sidebar_position: 1
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Autocomplete in SQL: prefix and typo search

A type-ahead box wants the handful of terms that start with what the user typed so far, ranked by how popular they are. SereneDB walks the matching terms inside the [inverted index](../../index.md) dictionary and [`ts_dict_count`](../../../reference/sql/functions/search/term-dictionary.md) supplies the popularity to rank them, so a keystroke costs a dictionary seek instead of a scan over the whole log.

Each row in the `searches` log below is one logged query stored as a keyword, so the whole string stays a single term and its document count is how many times that query was searched.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="search/recipes/results/autocomplete/setup" />

</details>

## Prefix suggestions

A `LIKE 'run%'` prefix on a keyword column is a term match, so the optimizer prunes the dictionary to the `run` branch and [`ts_dict_agg`](../../../reference/sql/functions/search/term-dictionary.md) returns only those terms. No document is read.

<SqlLogicTest id="search/recipes/results/autocomplete/example_001" />

## Rank by popularity

Suggestions are only useful in the right order. Pair the terms with their aligned `ts_dict_count` and sort on it so the most searched queries surface first.

<SqlLogicTest id="search/recipes/results/autocomplete/example_002" />

## Return the top few

A dropdown shows a few rows, not the whole branch. Order by popularity and `LIMIT` to the top suggestions.

<SqlLogicTest id="search/recipes/results/autocomplete/example_003" />

## Prefix with a matcher

[`ts_starts_with`](../../../reference/sql/functions/search/full-text.md#tsquery-constructors) is the matcher form of the same prefix and reads the same way inside a larger `@@` query.

<SqlLogicTest id="search/recipes/results/autocomplete/example_004" />

## Tolerate typos

Users mistype while they type. [`ts_levenshtein`](../../../reference/sql/functions/search/full-text.md#ts_levenshtein) with `starts_with := true` matches the queries that *start* within an edit of what was typed, so `runin` still completes to `running ...`. [`ts_dict_score`](../../../reference/sql/functions/search/term-dictionary.md) ranks closer starts first and the count breaks ties.

<SqlLogicTest id="search/recipes/results/autocomplete/example_005" />

## See also

- [Faceted Search](../../facets.md): count how many results sit behind each filter from the same dictionary
- [Term Dictionary](../../../reference/sql/functions/search/term-dictionary.md): the full `ts_dict_*` reference and the term-vs-document filtering rules
- [Wildcard Search](../matching/wildcards.md): `_` and `%` patterns beyond a leading prefix
