---
redirect_from:
    - /docs/sql/functions/search/term-dictionary
title: Faceted Search & Term Dictionary
sidebar_label: Term Dictionary
description: "Compute facet counts, distinct values and autocomplete suggestions from an inverted index's term dictionary with ts_dict_agg and related aggregates."
sidebar_position: 3
split: headings
---

<!-- markdownlint-disable MD001 -->

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Faceted navigation, distinct-value lists, autocomplete and min/max all ask one question: what values does this field hold and how are they distributed? The `ts_dict_*` aggregates answer it from a field's term dictionary in an [inverted index](../../../../search/index.md), without reading the documents, so facet counts over indexed text cost about as much as listing the field's distinct terms. They run against the index relation (`FROM my_index`), and for keyword-analyzed columns plain `count(DISTINCT)`, `min`, `max`, `array_agg(DISTINCT)` and `GROUP BY` facets are answered from the same dictionary [automatically](#implicit-rewrites).

For task-oriented walkthroughs see the [Faceted Search](../../../../search/facets.md), [Autocomplete](../../../../search/recipes/results/autocomplete.md) and [Spell Correction](../../../../search/recipes/matching/spell-correction.md) cookbook recipes.

:::note Inverted index only
The `ts_dict_*` aggregates read an inverted index's term dictionary, so they work over an inverted index relation (`FROM my_index`) and over a table with an inverted index on the column (`FROM my_table`), optionally filtered by `WHERE`. Over a table, they read the dictionary of the [first index created](../../statements/create-index.md#several-indexes-on-a-table-column) on the column. On a table column that no inverted index covers, the query fails with `ts_dict_agg(): column has no text term dictionary`. Point one at any other relation, or at a subquery that does more than filter its documents (`FROM (SELECT body FROM my_index ORDER BY id LIMIT 10)`), and the query fails with `ts_dict_agg() requires an inverted index scan in the same sub-query`.
:::

## Setup {#setup}

<details>
<summary>The examples on this page share one dataset. Expand to see the schema and sample data.</summary>

<SqlLogicTest id="sql/functions/term_dictionary/setup" />

`cat` and `promo` are keyword columns (the whole value is one term, the default when a column is listed with no dictionary), `body` uses a text dictionary (terms are lowercased tokens). The table option disables background compaction so the segments stay as the examples write them.

</details>

## Dictionary aggregates {#dictionary-aggregates}

| Function | Description |
| :--- | :--- |
| [`ts_dict_agg(column)`](#ts_dict_agg) | `LIST(VARCHAR)` of the field's terms, in no particular order. |
| [`ts_dict_raw_agg(column)`](#ts_dict_agg) | `LIST(BLOB)` of the raw term bytes. |
| [`ts_dict_count(column)`](#ts_dict_agg) | `LIST(INTEGER)`: live documents per term, aligned with `ts_dict_agg`. |
| [`ts_dict_freq(column)`](#ts_dict_agg) | `LIST(BIGINT)`: total term occurrences, aligned. Needs `frequency = true` on the dictionary. |
| [`ts_dict_score(column)`](#ts_dict_agg) | `LIST(FLOAT)`: per-term score of the `WHERE` condition that [selects the terms](#where) — the fuzzy similarity under `ts_levenshtein`, `1` otherwise. |
| [`ts_dict_min(column)`](#ts_dict_min) | The smallest live term. |
| [`ts_dict_max(column)`](#ts_dict_min) | The greatest live term. |

`ts_dict_agg`, `ts_dict_min` and `ts_dict_max` return text, so they reject a column whose terms are binary with `column has no text term dictionary`: a `BYTEA` column, unless its dictionary turns the bytes into text, as an [`sql`](../../statements/create-text-search-dictionary/sql.md) stage returning `VARCHAR` does, and a column whose dictionary emits binary terms, such as [`collate_tokens`](./tokenizers/collate-tokens.md) or [`generate_wildcard_ngrams`](./tokenizers/generate-wildcard-ngrams.md). `ts_dict_raw_agg` lists those terms, and the aligned lists work on them as on text.

On a `JSON` column that [indexes every path](../../../../search/json.md#indexing-every-path-of-a-json-column), `ts_dict_agg(doc)` and the other functions list the documents that are a string themselves, such as `'"red"'`, and return `NULL` when there are none. The values of one path come from a [`GROUP BY`](#implicit-rewrites) on its text.

#### `ts_dict_agg` and the aligned lists {#ts_dict_agg}

All list aggregates over the same column are positionally aligned, so `unnest` zips them into rows.

<SqlLogicTest id="sql/functions/term_dictionary/aligned_lists" />

**How it works.** Each term appears once, with its counts and frequencies summed over the whole index. The order of the terms is unspecified — sort or `list_sort` when order matters.

#### `ts_dict_min`, `ts_dict_max` {#ts_dict_min}

Scalar forms of the same read. A query that asks a field only for `min` and `max` finds those terms without listing the dictionary.

<SqlLogicTest id="sql/functions/term_dictionary/min_max" />

## Filtering the dictionary {#where}

Each `WHERE` condition does one of three things, depending on what it reads:

- **Selects terms:** comparisons on the aggregated column (`=`, `IN`, `LIKE`, `BETWEEN`, ranges and boolean combinations of them), and `@@` matches when it is a keyword column. On a keyword column, where each document has one term, this also selects documents.
- **Selects documents:** `@@` matches on a tokenized column, conditions on other columns (`id > 100`), and conditions on a whole array or on a `JSON` value indexed with a dictionary (`cardinality(tags) = 2`). The aggregates return the terms of the matching documents, counted over them: `ts_dict_agg(cat) ... WHERE body @@ ts_starts_with('err')` counts categories over the matching documents.
- **Filters the returned terms:** any other condition on the aggregated column, evaluated on each term (`length(body) = 5`).

What is rejected, with a hint:

- A condition on a column's value that the index can't answer and that uses `IN`, `OR` or a subquery.
- A condition on a column's value that calls `random()`, `nextval()` or another volatile function.
- On an index over a [view](../../../../search/views.md), a condition on a column that isn't [`INCLUDE`d](../../../../search/what-to-index.md#indexed-vs-included-columns).
- `@@` or one of its [shorthands](./full-text.md#convenience-predicates) inside another expression, such as `CASE WHEN body @@ 'err' THEN 1 ELSE 0 END = 1`.
- With aggregates over several columns, a condition that filters the returned terms, except on a keyword column.

To filter the returned terms in any other way, use an outer query: `SELECT t FROM (SELECT unnest(ts_dict_agg(body)) AS t FROM idx) sub WHERE t LIKE 'ap%'`.

<SqlLogicTest id="sql/functions/term_dictionary/where_predicates" />

In `EXPLAIN`, conditions the index answers show as `Index Filter:`, conditions on column values as `Column Filter:`, and filters on the returned terms as a `FILTER` node. Conditions that select documents make the aggregates read the matching documents too, which costs more on a large index than the dictionary alone.

:::note Scores
`ts_dict_score` is the similarity of a `ts_levenshtein` match on the aggregated keyword column and `1` otherwise. Combined by `AND` with an exact term, a list, a prefix or a range, the fuzzy match no longer decides and every score is `1`. An `OR` keeps the similarities only with branches the fuzzy match already accepts exactly, as `cat @@ (ts_starts_with('phon') || ts_levenshtein('phon', 1, starts_with := true))` does, ranking the exact completions first.
:::

:::note Fuzzy matching limits
[`sdb_levenshtein_max_terms`](../../../../search/visibility-and-maintenance.md#session-settings) caps a [`ts_levenshtein`](./full-text.md#ts_levenshtein) that selects documents, which can narrow the returned terms, but not one on the aggregated column. `ORDER BY ts_dict_score(...) DESC LIMIT k` over one fuzzy-matched column with no other condition on its terms stops early (`EXPLAIN` shows `Max Terms: k`) and returns the same rows as without the limit; equal scores are ordered by term when the score is the only sort key.
:::

## Standard SQL served from the dictionary {#implicit-rewrites}

For keyword-analyzed columns on the index relation, ordinary aggregates are answered from the dictionary too — no `ts_dict_*` spelling required:

| Query shape | Requirement |
| :--- | :--- |
| `count(DISTINCT col)`, `min(col)`, `max(col)` | keyword column |
| `array_agg(DISTINCT col)` | keyword column, `NOT NULL` |
| `SELECT col, count(*) ... GROUP BY col` (facets) | keyword column, or the text of a path of a `JSON` column |
| `SELECT col ... GROUP BY col` | keyword column, or the text of a path of a `JSON` column |
| `GROUP BY GROUPING SETS ((a), (b), ...)` | distinct single-column sets, at most one of them over a column that is not `NOT NULL` or over a path |

A keyword column here is a `VARCHAR` column. The text of a path is an expression such as `doc ->> 'plan'` over a `JSON` column that [indexes every path](../../../../search/json.md#indexing-every-path-of-a-json-column) with a `keyword()` dictionary; the other queries of the table read the documents of a `JSON` column. Every aggregate of the query must be one of these (adding `count(*)` without a `GROUP BY`, `sum(id)` or a second group key makes the query read the documents, with unchanged results). A `WHERE` may hold conditions on the aggregated or grouped column and `@@` matches on any indexed column; a `GROUP BY` also takes the other conditions the index evaluates and conditions on `INCLUDE`d columns, at most one of which computes over its column (such as `abs(amount) >= 100`). Any other condition, and any condition calling a volatile function such as `random()` or `nextval()`, makes the query read the documents. `EXPLAIN` shows `TsDict:` on the scan when the dictionary answers the query.

With a `WHERE`, a `GROUP BY` takes the way that is less work in each part of the index: it counts the rows of every value in the dictionary, or, where the condition leaves few rows for the number of values, it reads the values of those rows. So do `count(DISTINCT col)`, `array_agg(DISTINCT col)` and `ts_dict_agg` over a keyword column. A facet or a distinct count over a column with many values, such as a URL, therefore stays fast under a selective condition.

`GROUPING SETS` of single-column sets are answered together, counting every dimension's marginal in one pass over the dictionaries — the [faceted sidebar](../../../../search/facets.md#count-every-dimension-in-one-query) shape. Combining columns inside one set (`GROUP BY a, b`) asks for the cross-product, which the per-column dictionaries cannot answer, so that query reads the documents.

<SqlLogicTest id="sql/functions/term_dictionary/facets" />

Facets over a nullable column include the `NULL` group — no `NOT NULL` constraint needed. With `count(col)`, or with a `WHERE` condition on the faceted column itself, a nullable facet reads the documents.

<SqlLogicTest id="sql/functions/term_dictionary/facets_null" />

## Consistency under writes {#consistency}

The index relation reads the same snapshot as the rest of the transaction: it sees the inserts and deletes committed before that snapshot was taken, and the transaction's own. A deleted document stays in its segment until compaction rewrites it, but no query that sees the delete returns it: terms whose documents are all deleted are never returned, and `ts_dict_count`, `ts_dict_min` and `ts_dict_max` count and compare live documents only.

<SqlLogicTest id="sql/functions/term_dictionary/deletes" />

:::note ts_dict_freq is an index statistic
`ts_dict_freq` keeps counting occurrences from deleted documents until compaction rewrites the segment (`VACUUM (COMPACT_TABLE)` or the background task). Everything else on this page is exact.
:::
