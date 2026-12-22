---
redirect_from:
    - /docs/cookbook/search/fuzzy-search
title: "Fuzzy search in SQL: typo-tolerant matching with examples"
sidebar_label: Fuzzy Search
description: "Fuzzy search in SQL that tolerates typos: match terms within a Levenshtein edit distance with ts_levenshtein, or by n-gram similarity with ts_ngram."
sidebar_position: 8
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Fuzzy search in SQL: typo-tolerant matching with examples

Fuzzy search finds approximate matches despite typos, spelling variations or alternative forms. In SereneDB it is a predicate on an indexed column, so a misspelled search still finds its rows:

<SqlLogicTest id="search/recipes/matching/fuzzy-search/typo_tolerant" />

`serach` is one transposition away from `search`, so both titles that contain `search` match. `searching` and `research` are four and three edits from `serach`, more than the two edits `ts_levenshtein` allows a six-letter term, so those rows stay out.

SereneDB supports two approaches, each suited to different use cases. For how the algorithms work and what they cost, see [Fuzzy search algorithms, explained by the people who built one](https://serenedb.com/blog/fuzzy-search-algorithms).

## Similarity measures

### Levenshtein distance

Measures the minimum number of single-character edits (insertions, deletions, substitutions) to transform one string into another.

| From | To | Distance | Edits |
|---|---|---|---|
| `galaxy` | `galxy` | 1 | 1 deletion |
| `search` | `serach` | 2 | 2 substitutions |

### Damerau-Levenshtein distance

Extends Levenshtein by also counting **transpositions** (adjacent character swaps) as a single edit. This is more forgiving for common typos:

| From | To | Levenshtein | Damerau-Levenshtein |
|---|---|---|---|
| `galaxy` | `glaaxy` | 2 | 1 (transposition) |
| `search` | `saerch` | 2 | 1 (transposition) |

### N-gram similarity

Breaks strings into substrings of fixed length (bigrams, trigrams, etc.) and measures how many substrings are shared. Works better for longer strings and partial matches.

Example with bigrams (n=2):

| String | Bigrams |
|---|---|
| `hello` | `he`, `el`, `ll`, `lo` |
| `help` | `he`, `el`, `lp` |

Searching for `hello` finds `help` with similarity 2/4 = 0.5: two of the query's four bigrams, `he` and `el`, appear in `help` in the same order.

## When to use which

| Approach | Best for | Typical use case |
|---|---|---|
| **Levenshtein** | Short strings, exact typo correction | User name search, product codes, tags |
| **N-gram** | Longer strings, partial matching | Autocomplete, "did you mean?", document titles |

## Levenshtein matching with `ts_levenshtein`

Finds terms within a given edit distance. Uses Damerau-Levenshtein by default (transpositions count as one edit).

### Setup

Any text dictionary works — stemming should typically be disabled for fuzzy matching:

<SqlLogicTest id="search/recipes/matching/fuzzy-search/example_001" />

### Basic usage

<SqlLogicTest id="search/recipes/matching/fuzzy-search/example_002" />

### Disable transpositions

Use strict Levenshtein (no transposition counting):

<SqlLogicTest id="search/recipes/matching/fuzzy-search/example_003" />

### Prefix matching

Require an exact prefix before the fuzzy part, which narrows the candidates and speeds up the search:

<SqlLogicTest id="search/recipes/matching/fuzzy-search/example_004" />

To complete what the user is still typing, typos included, match the terms that *start* within the distance with `starts_with := true`; see [Autocomplete](../results/autocomplete.md#tolerate-typos).

### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| *column* | column | | Indexed text column |
| *term* | string | | Search term |
| *distance* | integer | | Max edit distance (0–4) |
| *transpositions* | boolean | `true` | Count transpositions as single edit |
| *prefix* | string | `''` | Required prefix before fuzzy matching |
| *starts_with* | boolean | `false` | Match the terms that start within the distance |

`transpositions` and `prefix` follow the distance by position or are given by name (`prefix := 'ca'`); `starts_with` is given by name only.

The number of dictionary terms the predicate expands to is capped by the [`sdb_levenshtein_max_terms`](../../visibility-and-maintenance.md#session-settings) session setting (default `50`, per index segment), keeping the terms closest to the query. `SET sdb_levenshtein_max_terms = 0` matches every term within the edit distance.

## N-gram matching with `ts_ngram`

Finds terms by n-gram similarity. Requires an index built with a `generate_ngrams` dictionary of one gram size, `min_gram` equal to `max_gram`.

### Setup

<SqlLogicTest id="search/recipes/matching/fuzzy-search/example_005" />

### Basic usage

<SqlLogicTest id="search/recipes/matching/fuzzy-search/example_006" />

### Tuning n-gram size

- **Bigrams** (min_gram=2, max_gram=2): More matches, less precision. Good for short terms.
- **Trigrams** (min_gram=3, max_gram=3): Fewer matches, more precision. Better for longer terms.

### Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| *column* | column | | Indexed text column (must use `generate_ngrams` dictionary) |
| *term* | string | | Search term |
| *threshold* | float | `0.7` | Minimum n-gram similarity (0.0–1.0) |

## Coming from PostgreSQL (pg_trgm) or Elasticsearch (fuzzy query)

| You use | In SereneDB |
|---|---|
| PostgreSQL `pg_trgm`: `similarity(a, b)` and `a % b` | `column @@ ts_ngram('term', threshold)` on a `generate_ngrams` index. The threshold is the share of the term's n-grams a value contains (default `0.7`); `pg_trgm` computes similarity in another way, so choose it again |
| PostgreSQL `pg_trgm`: `LIKE`, `ILIKE` and regular expressions | A `generate_wildcard_ngrams` index, see [Replace `pg_trgm`](../../../get-started/migration/postgresql-full-text-search.md#replace-pg_trgm) |
| PostgreSQL `fuzzystrmatch`: `levenshtein(a, b) <= n` | `column @@ ts_levenshtein('term', n, false)` to search an index; [`levenshtein`](../../../reference/sql/functions/text.md#levenshteins1-s2) and [`damerau_levenshtein`](../../../reference/sql/functions/text.md#damerau_levenshteins1-s2) compare two values |
| Elasticsearch [`fuzzy`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-fuzzy-query.html) query | `column @@ ts_levenshtein('term')` |
| `fuzziness: AUTO` | The automatic distance of `ts_levenshtein('term')`: `0` up to two characters, `1` for three to five, `2` from six |
| `fuzziness: N` | `ts_levenshtein('term', N)` |
| `transpositions` | `transpositions`, `true` by default in both |
| `prefix_length: N` | `ts_levenshtein('rest', distance, prefix := 'first N characters')` |
| `max_expansions` | The `sdb_levenshtein_max_terms` session setting, `50` by default |

[Migrating from Elasticsearch](../../../get-started/migration/elasticsearch/index.md) and [Migrating from PostgreSQL full-text search](../../../get-started/migration/postgresql-full-text-search.md) cover the rest of the query languages.

## Combining with other filters

Both fuzzy functions work with `AND`, `OR` and other search predicates:

<SqlLogicTest id="search/recipes/matching/fuzzy-search/example_007" />

## See also

- [Fuzzy search algorithms, explained by the people who built one](https://serenedb.com/blog/fuzzy-search-algorithms): edit distance, automata and n-grams in depth

- [CREATE INDEX](../../../reference/sql/statements/create-index.md)
- [CREATE TEXT SEARCH DICTIONARY](../../../reference/sql/statements/create-text-search-dictionary/index.md)
- [Phrase and Proximity Search](./phrases-and-proximity.md)
- [Spell Correction](./spell-correction.md): correct the input before you query instead of matching fuzzily at query time
- [Synonyms](./synonyms.md): match different words for the same thing rather than typos of one word
