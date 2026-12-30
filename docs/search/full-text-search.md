---
redirect_from:
    - /docs/sql/indexes/inverted/full-text-search
title: "Full-text search in SQL: phrases, fuzzy, prefix"
sidebar_label: Full-Text Search
description: "Search text columns of an inverted index with the @@ operator: phrases, prefix and fuzzy matches, and boolean queries. Highlight matches with ts_highlight."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

**Full-text search** in SereneDB finds the rows of a table or view whose text contains given words, phrases, word patterns or near spellings, and answers from an [inverted index](./index.md) in plain SQL.

If you are evaluating SereneDB as a [full-text search database with BM25 ranking](https://serenedb.com/use-cases/full-text-search-database), start there; this page is the reference for the `@@` operator and its query types.

Once a column is covered by an inverted index, you search it with the `@@` **match operator**. The left side is the indexed column; the right side is a query expression of type [`TSQUERY`](../reference/sql/types/tsquery.md). Queries select **from the index by name**:

```sql
SELECT ... FROM index_name WHERE column @@ query;
```

Most examples on this page use a `sentences` table whose `b` column is indexed with a lower-casing, non-stemming dictionary. Fuzzy matching uses `products`, n-gram matching `titles`, offsets `docs`, phrases without positions `notes` and range queries `prices`. Run the statements below in an empty database, and every example on the page runs in order:

<details>
<summary>Setup: schema and sample data</summary>

<SqlLogicTest id="search/full-text-search/setup" />

</details>

<DocCallout type="tip">

For a full reference of every function and operator, see [Full-Text Search Functions](../reference/sql/functions/search/full-text.md).

</DocCallout>

Every query family below produces a `TSQUERY`. The simplest is a bare string literal, which is analyzed by the column's [text search dictionary](../reference/sql/statements/create-text-search-dictionary/index.md) into one or more tokens; multi-token input matches any token (`OR` semantics):

<SqlLogicTest id="search/full-text-search/example_001" />

## Term and phrase search {#phrase-search}

[`ts_phrase`](../reference/sql/functions/search/full-text.md#ts_phrase) matches a run of tokens in order. It is fastest with `position` enabled on the column ([feature flags](./text-analysis.md#token-positions-and-feature-flags)); a column without it still answers phrases when the index keeps its text, see [Phrases without positions](#phrases-without-positions). The [Phrase and Proximity Search recipe](./recipes/matching/phrases-and-proximity.md) works through phrase, slop and proximity queries on sample data:

<SqlLogicTest id="search/full-text-search/example_002" />

The `##` operator builds a **proximity phrase** by chaining parts left to right:

- `a ## b` — `a` and `b` must be **strictly adjacent**, in order;
- `a ## N ## b` — exactly `N` tokens may sit between them;
- `a ## [min, max] ## b` — the gap may be anywhere in that range;
- the chain extends to any length — `a ## b ## c` — and each pair can carry its own gap, e.g. `a ## 1 ## b ## c`.

<SqlLogicTest id="search/full-text-search/example_012" />

<SqlLogicTest id="search/full-text-search/example_013" />

<SqlLogicTest id="search/full-text-search/example_016" />

**How phrase matching works.** A phrase matches only when its tokens occur **adjacent and in order**; proximity (`##`) relaxes "adjacent" to "within a gap". Tested against the document `quick brown fox jumps over lazy dog`:

| Query | Matches? | Why |
|---|:---:|---|
| `ts_phrase('quick brown')` | ✅ | `quick`, `brown` are adjacent, in order |
| `ts_phrase('brown quick')` | ❌ | both tokens present, but not in that order |
| `ts_phrase('quick fox')` | ❌ | `brown` sits between them — not contiguous |
| `'quick' ## 1 ## 'fox'` | ✅ | proximity allows exactly one token (`brown`) between |

### What can be chained with `##` {#phrase-parts}

Each side of a `##` is a single **phrase part**. A part may be:

- a **bare string**, the same part as [`ts_phrase`](../reference/sql/functions/search/full-text.md#ts_phrase) of it: the column's dictionary analyzes it, so with a dictionary that splits and lowercases words `'Quick Brown' ## 'fox'` matches `quick brown fox`, or
- one of [`ts_phrase`](../reference/sql/functions/search/full-text.md#ts_phrase), [`ts_starts_with`](../reference/sql/functions/search/full-text.md#ts_starts_with), [`ts_like`](../reference/sql/functions/search/full-text.md#ts_like), [`ts_regexp`](../reference/sql/functions/search/full-text.md#ts_regexp), [`ts_levenshtein`](../reference/sql/functions/search/full-text.md#ts_levenshtein), [`ts_any`](../reference/sql/functions/search/full-text.md#ts_any) or [`ts_between`](../reference/sql/functions/search/full-text.md#ts_between).

A `ts_phrase` part keeps all its segments and gaps, so `ts_phrase('quick', 1, 'fox') ## 'dog'` matches `quick brown fox dog`. A part is never sloppy: `slop := N` or `::slop(N)` on a part fails with `## part must not carry a slop modifier`. Nor does a part carry a width: `maxwidth := W` on a part fails with `## part must not carry maxwidth`. The strings of a `ts_any` part go through the column's dictionary too, and each one stands for a single position: a string the dictionary splits into several, such as `'quick fox'`, fails with `## ts_any phrase part term 'quick fox' spans several positions`.

These part types **mix freely**: any of them can occupy any position in a single chain, in any combination, with an independent gap between any pair — for example `ts_starts_with('qu') ## 1 ## ts_any(['fox', 'dog'])` chains a prefix part, a gap and an alternatives part.

The boolean operators `&&`, `||` and `!!` are **not** phrase parts — they combine *whole* queries, not positions within a phrase. So they cannot appear directly inside a `##` chain:

| Goal | ✅ Do this | ❌ Not this |
|---|---|---|
| Alternatives at one position | `'quick' ## ts_any(['brown', 'grey'])` | `'quick' ## ('brown' \|\| 'grey')` |
| Prefix / fuzzy at a position | `'quick' ## ts_starts_with('bro')` | — |
| AND / OR / NOT *around* a phrase | `('quick' ## 'brown') && 'dog'` | `'quick' ## ('brown' && 'dog')` |

In short: build the phrase with `##` and the allowed parts, then combine the finished phrase with other queries using `&&` / `||` / `!!` on the **outside**.

### Phrases without positions {#phrases-without-positions}

Leaving `position` out of a column's dictionary keeps the index smaller, and phrase queries on the column still work when the index also keeps the column's text. A table keeps every column. An index over a view keeps the column's text when it is listed in `INCLUDE` as well as in `USING inverted`, which an index on a table accepts too:

<SqlLogicTest id="search/full-text-search/phrase_without_positions" />

An [indexed expression](../reference/sql/statements/create-index.md) such as `(lower(body))` is kept by listing it a second time with `included()`, as in `USING inverted (id, (lower(body)) words, (lower(body)) included())`, also when it reads several columns. Keeping only the columns the expression reads in `INCLUDE` is not enough. A JSON expression such as `(content->'v')` works the same way: its strings match as the index analyzes them, and a JSON number, boolean or `null` never matches a phrase.

Every phrase form returns the same rows as with `position`: gaps, `[min, max]` intervals and `slop` in `ts_phrase`, `##` chains with pattern parts, `phraseto_tsquery` and the phrases of `to_tsquery` and `websearch_to_tsquery`, on plain, `TEXT[]` and [shingle](../reference/sql/functions/search/tokenizers/generate-shingles.md#phrase-search) columns. The exception is a phrase with `maxwidth` on a shingle column: without `position` it matches word by word, so it needs `OUTPUT_UNIGRAMS`. Scores are the same too, except that a ranked phrase with a `ts_levenshtein` part scores each fuzzy word like an exact match, where `position` scores a closer word higher. On a column without `frequency`, a ranked phrase gives every row the same score.

A phrase without `position` is slower than with it, and the more rows contain all of its words and the longer their text, the slower it gets. A phrase of rare words costs little; a phrase of common words over long texts is where `position` pays off. A ranked query with a `LIMIT` on an index built with [`optimize_top_k`](./relevance.md#top-k-queries-and-wand-pruning) checks only the rows that can still make the top `k`, for the phrases that [prune](./relevance.md#top-k-queries-and-wand-pruning). Compressing the kept text, for example with `INCLUDE (body included (compression = 'zstd'))`, shrinks the index further but makes phrases several times slower.

`EXPLAIN` shows where a phrase's text is checked:

<SqlLogicTest id="search/full-text-search/phrase_without_positions_plan" />

- `Verify: table filter`: the phrase is listed under `Table Filter` and checked together with the query's other filters, and the `Index Filter` looks up its words. This is the cheaper form when other conditions reject many rows. A phrase gets it when every row has to match it and the query doesn't rank by its score: no ranking, a constant score, or the phrase or a group around it scored with [`::score('constant(1)')` or `::score(NULL)`](../reference/sql/functions/search/scoring.md#score-modifier).
- `Verify: inline`: the phrase stays in the `Index Filter` and is checked as the index finds the rows. This applies to a phrase ranked by its score, under `OR` or `NOT`, in a query ranked by vector distance or calling [`ts_offsets`](../reference/sql/functions/search/highlighting.md), in `ts_dict_agg`, and with a `ts_levenshtein` part while [`sdb_levenshtein_max_terms`](./visibility-and-maintenance.md#session-settings) isn't `0`.

Without `position` and without the column's text, a phrase of two or more words fails with `ts_phrase on a column without positions needs the column's text in the index`. On a list of JSON values only `position` answers a phrase: without it, the phrase fails with `ts_phrase on a list of JSON values needs positions`, even when the column's text is in the index. On a column indexed without a dictionary, which holds each value as one term, a phrase of two or more parts fails with `ts_phrase on a column without a text search dictionary matches only whole values`. Each message starts with the call that holds the phrase: `ts_phrase`, `##` or `to_tsquery`.

## Prefix, wildcard and regex

[`ts_starts_with`](../reference/sql/functions/search/full-text.md#ts_starts_with) matches any token with the given prefix:

<SqlLogicTest id="search/full-text-search/example_009" />

[`ts_like`](../reference/sql/functions/search/full-text.md#ts_like) matches tokens against a SQL `LIKE` pattern (`%` = any run of characters, `_` = a single character):

<SqlLogicTest id="search/full-text-search/example_010" />

[`ts_regexp`](../reference/sql/functions/search/full-text.md#ts_regexp) matches tokens against a regular expression. The default syntax is Perl-compatible (RE2); pass `'posix'` for POSIX ERE:

<SqlLogicTest id="search/full-text-search/example_011" />

**How pattern matching works.** Each pattern is tested against the indexed **tokens**, not the raw field. Against the tokens of `quick brown fox jumps over lazy dog`:

| Query | Matching token | Note |
|---|---|---|
| `ts_starts_with('qu')` | `quick` | any token with that prefix |
| `ts_like('%zy')` | `lazy` | `%` = any run of chars, `_` = one char |
| `ts_regexp('f.x')` | `fox` | RE2 by default; `'posix'` for POSIX ERE |

## Fuzzy and similarity search

[`ts_levenshtein`](../reference/sql/functions/search/full-text.md#ts_levenshtein) matches tokens within a given edit distance — typo-tolerant search:

<SqlLogicTest id="search/full-text-search/example_022" />

[`ts_ngram`](../reference/sql/functions/search/full-text.md#ts_ngram) matches by n-gram similarity against an [n-gram-tokenized](../reference/sql/functions/search/tokenizers/generate-ngrams.md) column; the optional threshold (0–1) trades precision for recall:

<SqlLogicTest id="search/full-text-search/example_023" />

**How fuzzy matching works.** Each query term matches any indexed token within the given [edit distance](https://en.wikipedia.org/wiki/Levenshtein_distance): insertions, deletions and substitutions, and by default also a swap of two adjacent characters, which is why `act` matches `cat` at distance 1 above:

| Query | Closest token | Edit distance | `ts_levenshtein(…, 1)` |
|---|---|:---:|:---:|
| `jumxs` | `jumps` | 1 | ✅ |
| `cats` | _none within 1_ | ≥ 2 | ❌ |

See the [Fuzzy Search](./recipes/matching/fuzzy-search.md) recipe for a deeper walkthrough.

## Boolean composition

Build compound queries from `TSQUERY` expressions with `||` (OR), `&&` (AND) and the unary `!!` (NOT):

<SqlLogicTest id="search/full-text-search/example_003" />

<SqlLogicTest id="search/full-text-search/example_004" />

<SqlLogicTest id="search/full-text-search/example_005" />

When the alternatives are a list, [`ts_any`](../reference/sql/functions/search/full-text.md#ts_any) (OR) and [`ts_all`](../reference/sql/functions/search/full-text.md#ts_all) (AND) are more convenient. `ts_any` takes an optional minimum number of alternatives that must match:

<SqlLogicTest id="search/full-text-search/example_006" />

<SqlLogicTest id="search/full-text-search/example_007" />

<SqlLogicTest id="search/full-text-search/example_008" />

[`ts_compound`](../reference/sql/functions/search/full-text.md#ts_compound) builds an Elasticsearch-style boolean query from `must`, `must_not` and `should` buckets:

<SqlLogicTest id="search/full-text-search/example_021" />

## Range queries {#range-queries}

Numeric, `UUID`, temporal, boolean, text and `BLOB` columns support range matching. On a text column each bound is analyzed with the column's dictionary and must give one token, so `keyword`, `normalize_tokens` and `collate_tokens` dictionaries work, and so does a tokenizing one for single-token bounds. [`ts_between`](../reference/sql/functions/search/full-text.md#ts_between) takes lower and upper bounds (either may be `NULL` for unbounded) and inclusivity flags; [`ts_lt`](../reference/sql/functions/search/full-text.md#ts_lt), `ts_le`, `ts_gt` and `ts_ge` are single-bound shortcuts:

<SqlLogicTest id="search/full-text-search/example_014" />

<SqlLogicTest id="search/full-text-search/example_015" />

A bound on a numeric column may be of any numeric type and selects the rows the same comparison selects on the table: a bound the column can't hold exactly, such as `5.125` on a `DECIMAL(9,2)` column or `6.5` on an `INTEGER` column, keeps the values on its side, and an equality with such a value matches no row. A bound outside the column type's range keeps every value or none. A `UUID` column takes `UUID` bounds and orders its values like their text:

<SqlLogicTest id="search/full-text-search/range_bounds_by_column_type" />

On a numeric, `UUID` or temporal column other than an array, `count(*)` of a range, of an `IN` list, or of either `OR`ed with `IS NULL` is answered from the index's statistics without reading the matching rows, except in segments with deleted rows. A range that admits most of a column's values costs about as much as the values it leaves out.

See the [Range Queries](./recipes/matching/ranges.md) recipe for lexicographic ordering details.

## PostgreSQL-compatible query parsers

For compatibility with PostgreSQL full-text search, SereneDB accepts the familiar parser functions. They produce a `TSQUERY` from a single string. Note these are SereneDB inverted-index queries, not PG `tsvector`/`tsquery`. [Move PostgreSQL full-text search to SereneDB](../get-started/migration/postgresql-full-text-search.md) shows how to replace a `tsvector` column and its queries.

- [`plainto_tsquery`](../reference/sql/functions/search/full-text.md#postgresql-compatible-parsers) — tokenize and `AND` the terms:

  <SqlLogicTest id="search/full-text-search/example_017" />

- [`phraseto_tsquery`](../reference/sql/functions/search/full-text.md#postgresql-compatible-parsers) — treat the input as a phrase:

  <SqlLogicTest id="search/full-text-search/example_018" />

- [`to_tsquery`](../reference/sql/functions/search/full-text.md#to_tsquery) — parse a Lucene-style query string (`AND`/`OR`, `+`required / `-`excluded, `*` prefix, `~` fuzzy, `"phrase"`, grouping, `^` boost):

  <SqlLogicTest id="search/full-text-search/example_019" />

- [`websearch_to_tsquery`](../reference/sql/functions/search/full-text.md#postgresql-compatible-parsers) — web-search syntax, where quoted substrings are phrases and `OR` separates alternatives:

  <SqlLogicTest id="search/full-text-search/example_020" />

## Highlighting {#highlighting}

[Highlighting Search Results](./highlighting.md) shows how to use your own tags and cut short snippets around each hit; this section lists the functions.

[`ts_highlight`](../reference/sql/functions/search/highlighting.md) wraps matched terms in markup. Its standalone form takes a text and an array of start/end byte offsets (such as those produced by `ts_offsets`); the default markup is `<b>...</b>`, and `StartSel`/`StopSel` options override it:

<SqlLogicTest id="search/full-text-search/example_026" />

[`ts_offsets`](../reference/sql/functions/search/highlighting.md) returns the byte offsets of the matched tokens as interleaved `start, end` pairs — the building block for custom highlighting in the client. Enabling `offset` on the column stores those offsets in the index; without it they are recomputed for each matching row:

<SqlLogicTest id="search/full-text-search/example_027" />

## Convenience predicates

Several wrapper functions read more naturally than `col @@ ts_*(...)` and expand to exactly that — [`phrase_matches`](../reference/sql/functions/search/full-text.md#phrase_matches), [`has_all_tokens`](../reference/sql/functions/search/full-text.md#has_all_tokens), [`has_any_tokens`](../reference/sql/functions/search/full-text.md#has_any_tokens), [`ngram_matches`](../reference/sql/functions/search/full-text.md#ngram_matches) and [`levenshtein_matches`](../reference/sql/functions/search/full-text.md#levenshtein_matches). Plain SQL [`IS NULL` / `IS NOT NULL`](../reference/sql/functions/search/full-text.md#is-null) on an indexed column is answered by the index as well. See the [function reference](../reference/sql/functions/search/full-text.md) for the full list.

## Inspecting the query plan

A full-text search is part of the SQL query plan: `@@` appears in it as an **`IRESEARCH_SCAN`** over the inverted index, with the search as the scan's `Index Filter`. `EXPLAIN` shows it:

<SqlLogicTest id="search/full-text-search/inspect_plan" />

When the query keeps only some of the matches — `ORDER BY … LIMIT k`, a plain `LIMIT`, or `USING SAMPLE k ROWS`, with `k` up to [`late_materialization_lookup_max_rows`](../reference/settings.md#query-execution-and-the-optimizer) (2048 by default) — the columns it only returns are read for the rows it keeps, not for every match. The scan produces just what the sort and the filters need, plus an `iresearch_pk` that identifies each row in the index, and a `LOOKUP_JOIN` above the `TOP_N` or `LIMIT` reads the other columns of the kept rows by it (`Key: iresearch_pk`):

<SqlLogicTest id="search/full-text-search/inspect_plan_lookup_join" />

Columns the index stores (`INCLUDE`d columns) are read from the index, by a `LOOKUP_JOIN` with an `IRESEARCH_SCAN` on its right. Other columns are read from the indexed table or view. When the query also returns stored columns, or its sort or filters already read a column the index does not store, those columns are read by a `LOOKUP_JOIN` with an `INDEX_SOURCE` on its right, keyed by the row's [identity in the source](./views.md#row-identity), which `Key` names as the source does (`Key: rowid` for a table); otherwise the `LOOKUP_JOIN` into the index reads them as well. A query can therefore show two `LOOKUP_JOIN`s, one above the other.

A predicate the index cannot serve shows up as a `Column Filter` instead, checked row by row after the scan. A condition the index can only narrow down — a [phrase without `position`](#phrases-without-positions), a [geo predicate](./geospatial-search.md#how-rows-are-checked) or a [`ts_like`](../reference/sql/functions/search/tokenizers/generate-wildcard-ngrams.md) pattern the grams can't decide alone — keeps its lookup in the `Index Filter` and lists the exact check under `Table Filter`, where it runs with the query's other filters.

A search composes with the rest of SQL: a `JOIN`, a `GROUP BY`, or an `ORDER BY <scorer>` over the same query is planned and run as one statement. See [Profiling](../analytics/performance/query-plans.md#search-queries) for reading the profile of a search, and [Ranking](./relevance.md#top-k-queries-and-wand-pruning) for the WAND-optimized `Top: k, optimized` plan.

## Relevance ranking {#relevance-ranking}

Matching is a yes/no filter. To score and order matches by relevance — `BM25` and other scorers, boosting, and WAND-accelerated top-K queries — see the dedicated [Ranking](./relevance.md) page.

## See also

- [Inverted Index](./index.md) — creating the index
- [Full-Text Search Functions](../reference/sql/functions/search/full-text.md) — complete function reference
- [Search Functions](../reference/sql/functions/search/index.md) — every function for full-text, vector and geospatial search
- [`tsquery` data type](../reference/sql/types/tsquery.md)
- [Match Several Terms](./recipes/matching/several-terms.md) — rows that contain at least N of a list of terms
- [Vector Search](./vector-search.md) · [Hybrid Search](./hybrid-search.md) · [Geospatial Search](./geospatial-search.md)
- [Search cookbook](./recipes/index.md)
