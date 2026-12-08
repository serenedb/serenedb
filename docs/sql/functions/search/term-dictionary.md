---
title: Faceted Search & Term Dictionary
sidebar_label: Term Dictionary
sidebar_position: 3
split: headings
---

<!-- markdownlint-disable MD001 -->

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Faceted navigation, distinct-value lists, autocomplete and min/max all ask one question: what values does this field hold and how are they distributed? The `ts_dict_*` aggregates answer it from a field's term dictionary in an [inverted index](../../indexes/inverted/index.md), without reading the documents, so facet counts over indexed text cost about as much as listing the field's distinct terms. They run against the index relation (`FROM my_index`), and for keyword-analyzed columns plain `count(DISTINCT)`, `min`, `max`, `array_agg(DISTINCT)` and `GROUP BY` facets are answered from the same dictionary [automatically](#implicit-rewrites).

For task-oriented walkthroughs see the [Faceted Search](../../../cookbook/search/faceted-search.md), [Autocomplete](../../../cookbook/search/autocomplete.md) and [Spell Correction](../../../cookbook/search/spell-correction.md) cookbook recipes.

:::note Inverted index only
The `ts_dict_*` aggregates read an inverted index's on-disk dictionary, so they only work over an inverted index relation (`FROM my_index`), optionally filtered by `WHERE`. Point one at a base table or any other relation, or at a subquery over the index that limits, orders, offsets, samples, joins, deduplicates or windows its documents (`FROM (SELECT body FROM my_index ORDER BY id LIMIT 10)`), and the query fails with `ts_dict_agg() requires an inverted index scan in the same sub-query`.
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

`ts_dict_agg`, `ts_dict_min` and `ts_dict_max` return text, so they reject a column whose terms are binary with `column has no text term dictionary`: a `BYTEA` column, unless its dictionary turns the bytes into text, as an [`sql`](../../statements/create_text_search_dictionary/sql.md) stage returning `VARCHAR` does, and a column whose dictionary emits binary terms, such as [`collate_tokens`](./tokenizers/collate_tokens.md) or [`generate_wildcard_ngrams`](./tokenizers/generate_wildcard_ngrams.md). `ts_dict_raw_agg` lists those terms, and the aligned lists work on them as on text.

#### `ts_dict_agg` and the aligned lists {#ts_dict_agg}

All list aggregates over the same column are positionally aligned, so `unnest` zips them into rows.

<SqlLogicTest id="sql/functions/term_dictionary/aligned_lists" />

**How it works.** Each term appears once, with its counts and frequencies summed over the whole index. The order of the terms is unspecified — sort or `list_sort` when order matters.

#### `ts_dict_min`, `ts_dict_max` {#ts_dict_min}

Scalar forms of the same read. A query that asks a field only for `min` and `max` finds those terms without listing the dictionary.

<SqlLogicTest id="sql/functions/term_dictionary/min_max" />

## Filtering the dictionary {#where}

A `WHERE` clause splits by what each conjunct means:

- **Term matching** — comparisons on the enumerated field (`=`, `IN`, `LIKE 'x%'`, `BETWEEN`, range comparisons and boolean combinations of them) select terms directly. An exact `=`, or a pattern that can only match a short list of words, looks its terms up; `=`, prefix and range conditions limit the read to their key range; up to four patterns (`LIKE` with wildcards, a regex) and one fuzzy match (`@@ ts_levenshtein` on a keyword column) are matched together in one pass over the dictionary, and any further condition is checked on each term that pass returns. On a keyword column this is also exactly document filtering, since each document carries one term.
- **Document filtering** — any [`@@ ts_*`](./full-text.md#tsquery-constructors) matcher on a tokenized column, and conditions on *other* indexed columns, filter documents: the aggregate returns **all terms of matching documents** with counts over that document set. `ts_dict_agg(cat) ... WHERE body @@ ts_starts_with('err')` is facet counting: category terms over the documents that match. The search runs once, not once per term. An `@@` match or one of its [shorthands](./full-text.md#convenience-predicates) runs only in the index: inside an expression the index can't evaluate, such as `CASE WHEN body @@ 'err' THEN 1 ELSE 0 END = 1`, it is rejected.
- **Scalar predicates** on the enumerated field that the index can't answer (`length(col) = 5`, expressions over the term text) filter the returned term rows, also when the column is `INCLUDE`d. On a `BYTEA` column they see the terms as bytes; a column whose dictionary emits binary terms rejects them with `ts_dict_agg() WHERE evaluates scalar post-filters over text terms only`. In a query with `ts_dict_*` aggregates over several columns they are rejected, except on a keyword column, where they filter documents by the column's value as described next.
- **Column values** — a condition that reads one column and is none of the above filters documents by the column's value. An index on a table reads every column of the table; an index over a [view](../../indexes/inverted/views.md) reads only its [`INCLUDE`d](../../indexes/inverted/modeling.md#indexed-vs-included-columns) columns and rejects a condition on another one, with a hint to add it. A condition on a whole array (`cardinality(tags) = 2`, `tags[1] = 'x'`) is one of these, since a term row holds one element, and so is a condition on a `JSON` column indexed with a dictionary, whose terms are its string values without the JSON quotes. Such a condition can't use `IN`, `OR` or a subquery.

Filtering the *emitted terms* by arbitrary conditions belongs to the outer query (or a `HAVING` on the term key): `SELECT t FROM (SELECT unnest(ts_dict_agg(body)) AS t FROM idx) sub WHERE t LIKE 'ap%'` is answered from the dictionary like the term-matching conditions above.

<SqlLogicTest id="sql/functions/term_dictionary/where_predicates" />

`EXPLAIN` shows the split: the conditions the index answers appear as `Index Filter:` inside the `IRESEARCH_SCAN` box, conditions on column values as `Column Filter:`, and the scalar predicates as a `FILTER` node above it.

:::note Filtered enumeration runs in parallel
An unfiltered enumeration reads the dictionary alone, in one pass. A filter, or deletes not yet compacted, make the counts depend on the documents; a large index is then counted on several threads at once, each over its own range of documents. Queries that ask only for `min` and `max` read just the terms they return.
:::

:::note Scores come from the condition that selects the terms
`ts_dict_score` reflects only the condition that selects the terms: a comparison or a matcher on a keyword column, not a `@@ ts_*` document filter over a tokenized column. Of several such conditions joined by `AND`, an exact term, a list of terms, a prefix or a range selects before a pattern or a fuzzy match does. In `cat @@ ts_starts_with('p') AND cat @@ ts_levenshtein('phon', 2)` the prefix selects, so every score is `1`; without the prefix condition the scores become similarities.

Some ORs score like the `ts_levenshtein` alone and take the top-*k* bound below: those that pair a `ts_levenshtein` with exact matches it already accepts at distance 0. That is its own text, and with `starts_with := true` also a `ts_starts_with` whose text starts with it. So `cat @@ (ts_starts_with('phon') || ts_levenshtein('phon', 1, starts_with := true))` ranks the exact completions first, at `1`. Any other OR scores every term `1`.
:::

:::note The fuzzy expansion cap follows the field
A [`ts_levenshtein`](./full-text.md#ts_levenshtein) predicate on the enumerated field is exempt from [`sdb_levenshtein_max_terms`](../../indexes/inverted/maintenance.md#session-settings), because there the terms are the result. One that filters documents keeps the cap:

```sql
SELECT unnest(ts_dict_agg(cat)) FROM idx
WHERE cat @@ ts_levenshtein('phon', 2)      -- enumerates: uncapped
  AND body @@ ts_levenshtein('quikc', 2);   -- filters documents: capped
```

Since the aggregate returns terms of *matching* documents, capping the second predicate also narrows the terms returned.

A top-*k* by score bounds the enumeration instead: with `ORDER BY ts_dict_score(...) DESC LIMIT k` over one fuzzy-enumerated field and nothing else filtering its terms, the query reads only the terms that can still reach the first *k*, and EXPLAIN shows `Max Terms: k`, or `k with ties` when a later sort key such as `ts_dict_count` has to see every term tied with the *k*-th. The rows are the ones the unbounded query returns; when the score is the only sort key, ties are broken by term.
:::

## Standard SQL served from the dictionary {#implicit-rewrites}

For keyword-analyzed columns on the index relation, ordinary aggregates are answered from the dictionary too — no `ts_dict_*` spelling required:

| Query shape | Requirement |
| :--- | :--- |
| `count(DISTINCT col)`, `min(col)`, `max(col)` | keyword column |
| `array_agg(DISTINCT col)` | keyword column, `NOT NULL` |
| `SELECT col, count(*) ... GROUP BY col` (facets) | keyword column |
| `SELECT col ... GROUP BY col` | keyword column |
| `GROUP BY GROUPING SETS ((a), (b), ...)` | distinct single-column sets over `NOT NULL` keyword columns |

Every aggregate of the query must be one of these (adding `count(*)` without a `GROUP BY`, `sum(id)` or a second group key makes the query read the documents, with unchanged results), and any `WHERE` must reference the grouped column only. `EXPLAIN` shows `TsDict:` on the scan when the dictionary answers the query.

`GROUPING SETS` of single-column sets are answered together, counting every dimension's marginal in one pass over the dictionaries — the [faceted sidebar](../../../cookbook/search/faceted-search.md#count-every-dimension-in-one-query) shape. Combining columns inside one set (`GROUP BY a, b`) asks for the cross-product, which the per-column dictionaries cannot answer, so that query reads the documents.

<SqlLogicTest id="sql/functions/term_dictionary/facets" />

Facets over a nullable column include the `NULL` group — no `NOT NULL` constraint needed. A nullable facet is answered from the dictionary only in the bare shape: with a `WHERE` clause or `count(col)` the query reads the documents.

<SqlLogicTest id="sql/functions/term_dictionary/facets_null" />

## Consistency under writes {#consistency}

The index relation reads the same snapshot as the rest of the transaction: it sees the inserts and deletes committed before that snapshot was taken, and the transaction's own. A deleted document stays in its segment until compaction rewrites it, but no query that sees the delete returns it: terms whose documents are all deleted are never returned, and `ts_dict_count`, `ts_dict_min` and `ts_dict_max` count and compare live documents only.

<SqlLogicTest id="sql/functions/term_dictionary/deletes" />

:::note ts_dict_freq is an index statistic
`ts_dict_freq` keeps counting occurrences from deleted documents until compaction rewrites the segment (`VACUUM (COMPACT_TABLE)` or the background task). Everything else on this page is exact.
:::
