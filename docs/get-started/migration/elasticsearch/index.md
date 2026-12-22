---
redirect_from:
    - /docs/sql/indexes/inverted/migrating-from-elasticsearch
title: Migrating from Elasticsearch
description: "Map Elasticsearch queries, analyzers and aggregations to SereneDB SQL. Tables list the inverted index function or SQL clause that replaces each feature."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

If you are coming from Elasticsearch or OpenSearch, most search features map onto SereneDB's [inverted index](../../../search/index.md) and plain SQL. This page maps the concepts side by side; each Elasticsearch feature links to its reference. The biggest shift is that **search and analytics are both just SQL** — you filter with `@@` and aggregate with `GROUP BY` in the same query, against the same database that holds your relational data.

Existing Elasticsearch clients can also talk to SereneDB directly: the [Elasticsearch API](../../../integrations/elasticsearch-api.md) serves index, document and search requests for a subset of the Query DSL.

[Full-text search database](https://serenedb.com/use-cases/full-text-search-database) shows what BM25 search in SQL looks like end to end, if you are still deciding whether to move.

## Key differences

| Aspect | Elasticsearch | SereneDB |
|---|---|---|
| Query language | Query DSL (JSON) | SQL — `@@`, `ORDER BY`, `GROUP BY` |
| Data model | Documents in indices | Rows in tables, with an inverted index beside the columnar data |
| Schema & types | Dynamic field mappings, JSON types | Typed SQL columns; per-column [operator classes](../../../search/index.md#operator-classes-and-fields) pick how each is indexed |
| Search types | Separate field types — `text`, `dense_vector`, `geo_*` | One inverted index spans full-text, [vector](../../../search/vector-search.md) and [geospatial](../../../search/geospatial-search.md) |
| Analyzer config | Analyzers, tokenizers, token filters | [Text search dictionaries](../../../search/text-analysis.md) — templates + `pipeline` |
| Relevance | BM25 by default | BM25 by default, plus other [scorers](../../../search/relevance.md) |
| Aggregations + hits | One request, two result trees | One SQL query — filter + `GROUP BY` / window |
| Transactions | None across documents | Full ACID |
| Joins | Limited (nested / parent-child) | Native SQL joins |
| Deployment | Distributed JVM cluster | Single binary, PostgreSQL wire protocol |

## Migration tips

- Model each Elasticsearch index as a table plus an inverted index; map field mappings to [operator classes](../../../search/index.md#operator-classes-and-fields).
- Replace analyzer definitions with [text search dictionaries](../../../search/text-analysis.md).
- Replace the Query DSL with `WHERE … @@ …` for matching and `ORDER BY <scorer>` for relevance; see [Full-Text Search](../../../search/full-text-search.md) and [Ranking](../../../search/relevance.md).

## Query capabilities

| Elasticsearch | SereneDB | Notes |
|---|:---:|---|
| [`match`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-query.html) | ✅ | `col @@ 'terms'` ([Full-Text Search](../../../search/full-text-search.md)) |
| [`match_phrase`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-query-phrase.html) / proximity | ✅ | [`ts_phrase`](../../../reference/sql/functions/search/full-text.md#ts_phrase), [`##` operator](../../../reference/sql/functions/search/full-text.md#a--b-phrase) |
| [`prefix`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-prefix-query.html) / [`wildcard`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-wildcard-query.html) / [`regexp`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-regexp-query.html) | ✅ | [`ts_starts_with`](../../../reference/sql/functions/search/full-text.md#ts_starts_with), [`ts_like`](../../../reference/sql/functions/search/full-text.md#ts_like), [`ts_regexp`](../../../reference/sql/functions/search/full-text.md#ts_regexp) |
| [`fuzzy`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-fuzzy-query.html) | ✅ | [`ts_levenshtein`](../../../reference/sql/functions/search/full-text.md#ts_levenshtein); plus [`ts_ngram`](../../../reference/sql/functions/search/full-text.md#ts_ngram) n-gram similarity (no ES equivalent) |
| [`bool`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-bool-query.html) | ✅ | [`&&`](../../../reference/sql/functions/search/full-text.md#a--b-and) [`\|\|`](../../../reference/sql/functions/search/full-text.md#a--b-or) [`!!`](../../../reference/sql/functions/search/full-text.md#-a-not), [`ts_compound`](../../../reference/sql/functions/search/full-text.md#ts_compound); see [Elasticsearch bool query in SQL](./bool-query.md) |
| [`term`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-term-query.html) / [`terms`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-terms-query.html) | ✅ | verbatim columns; [`ts_any`](../../../reference/sql/functions/search/full-text.md#ts_any) / [`ts_all`](../../../reference/sql/functions/search/full-text.md#ts_all) |
| [`range`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-range-query.html) | ✅ | [`ts_between`](../../../reference/sql/functions/search/full-text.md#ts_between), [`ts_lt`](../../../reference/sql/functions/search/full-text.md#ts_lt)/[`le`](../../../reference/sql/functions/search/full-text.md#ts_le)/[`gt`](../../../reference/sql/functions/search/full-text.md#ts_gt)/[`ge`](../../../reference/sql/functions/search/full-text.md#ts_ge) |
| [`query_string`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-query-string-query.html) | ✅ | [`to_tsquery`](../../../reference/sql/functions/search/full-text.md#to_tsquery), [`websearch_to_tsquery`](../../../reference/sql/functions/search/full-text.md#websearch_to_tsquery); `a*~N` is a fuzzy prefix in `to_tsquery`, where `query_string` drops the `~N` |
| [`more_like_this`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-mlt-query.html) | ⚠️ | No direct function; use the [`minhash`](../../../reference/sql/functions/search/tokenizers/minhash.md) scalar function or [vector](../../../search/vector-search.md) similarity |

## Function mapping

The detailed mapping from each Elasticsearch query to the specific SereneDB function — the left column links to the Elasticsearch reference, the right to the SereneDB function reference:

| Elasticsearch query | SereneDB function |
|---|---|
| [`match`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-query.html) | a bare string, or [`ts_tokenize`](../../../reference/sql/functions/search/full-text.md#ts_tokenize) |
| [`match`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-query.html) (`operator: and`) | [`plainto_tsquery`](../../../reference/sql/functions/search/full-text.md#plainto_tsquery) |
| [`match`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-query.html) (`minimum_should_match`) | [`query::min_match(K)`](../../../reference/sql/functions/search/full-text.md#query-min_matchk), for example `body @@ 'quick red fox'::min_match(2)` |
| [`match_phrase`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-query-phrase.html) | [`ts_phrase`](../../../reference/sql/functions/search/full-text.md#ts_phrase) / [`phraseto_tsquery`](../../../reference/sql/functions/search/full-text.md#phraseto_tsquery) |
| [`match_phrase`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-query-phrase.html) (`slop`) | [`ts_phrase`](../../../reference/sql/functions/search/full-text.md#ts_phrase) with `slop := N` or `::slop(N)`; [how slop is counted](https://serenedb.com/blog/phrases-gaps-intervals-slop#slop) |
| [`prefix`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-prefix-query.html) | [`ts_starts_with`](../../../reference/sql/functions/search/full-text.md#ts_starts_with) |
| [`wildcard`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-wildcard-query.html) | [`ts_like`](../../../reference/sql/functions/search/full-text.md#ts_like) |
| [`regexp`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-regexp-query.html) | [`ts_regexp`](../../../reference/sql/functions/search/full-text.md#ts_regexp) |
| [`fuzzy`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-fuzzy-query.html) | [`ts_levenshtein`](../../../reference/sql/functions/search/full-text.md#ts_levenshtein) |
| _(no ES equivalent)_ | [`ts_ngram`](../../../reference/sql/functions/search/full-text.md#ts_ngram) — n-gram similarity |
| [`term`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-term-query.html) / [`terms`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-terms-query.html) | a verbatim token, [`ts_any`](../../../reference/sql/functions/search/full-text.md#ts_any) / [`ts_all`](../../../reference/sql/functions/search/full-text.md#ts_all) |
| [`terms_set`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-terms-set-query.html) | [`ts_any`](../../../reference/sql/functions/search/full-text.md#ts_any) with `min_match` |
| [`range`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-range-query.html) | [`ts_between`](../../../reference/sql/functions/search/full-text.md#ts_between), [`ts_lt`](../../../reference/sql/functions/search/full-text.md#ts_lt) / [`ts_le`](../../../reference/sql/functions/search/full-text.md#ts_le) / [`ts_gt`](../../../reference/sql/functions/search/full-text.md#ts_gt) / [`ts_ge`](../../../reference/sql/functions/search/full-text.md#ts_ge) |
| [`exists`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-exists-query.html) | Plain SQL [`IS NOT NULL` / `IS NULL`](../../../reference/sql/functions/search/full-text.md#is-null) — the index claims both on indexed columns. |
| [`bool`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-bool-query.html) | [`ts_compound`](../../../reference/sql/functions/search/full-text.md#ts_compound), or [`&&`](../../../reference/sql/functions/search/full-text.md#a--b-and) / [`\|\|`](../../../reference/sql/functions/search/full-text.md#a--b-or) / [`!!`](../../../reference/sql/functions/search/full-text.md#-a-not) |
| [`bool`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-bool-query.html) `should` across fields with `minimum_should_match` | [`(p1 OR p2 OR ...)::min_match(K)`](../../../reference/sql/functions/search/full-text.md#min-match) |
| [`query_string`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-query-string-query.html) | [`to_tsquery`](../../../reference/sql/functions/search/full-text.md#to_tsquery) |
| [`simple_query_string`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-simple-query-string-query.html) | [`websearch_to_tsquery`](../../../reference/sql/functions/search/full-text.md#websearch_to_tsquery) |
| [boost](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-boosting-query.html) (`^`) | [`^`](../../../reference/sql/functions/search/full-text.md#a--factor-boost) operator |
| [`_score`](https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-similarity.html) (BM25) | [`BM25`](../../../reference/sql/functions/search/scoring.md) and other [scorers](../../../reference/sql/functions/search/scoring.md) |
| [highlighting](https://www.elastic.co/guide/en/elasticsearch/reference/current/highlighting.html) | [`ts_highlight`](../../../reference/sql/functions/search/highlighting.md), [`ts_offsets`](../../../reference/sql/functions/search/highlighting.md) |
| [kNN](https://www.elastic.co/guide/en/elasticsearch/reference/current/knn-search.html) | [`<->`](../../../reference/sql/functions/vector.md) / [`<=>`](../../../reference/sql/functions/vector.md) / [`<+>`](../../../reference/sql/functions/vector.md) / [`<#>`](../../../reference/sql/functions/vector.md) + `ORDER BY … LIMIT` |
| [geo queries](https://www.elastic.co/guide/en/elasticsearch/reference/current/geo-queries.html) | [`ST_Intersects`](../../../reference/sql/functions/search/geo.md), [`ST_Contains`](../../../reference/sql/functions/search/geo.md), [`ST_Distance_*`](../../../reference/sql/functions/search/geo.md) |
| [analyzer test](https://www.elastic.co/guide/en/elasticsearch/reference/current/test-analyzer.html) | [`ts_lexize`](../../../reference/sql/functions/search/full-text.md#ts_lexize) |

## Text analysis

| Elasticsearch | SereneDB | Notes |
|---|:---:|---|
| [Tokenizers](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-tokenizers.html) | ✅ | [`split_text`](../../../reference/sql/functions/search/tokenizers/split-text.md), [`generate_ngrams`](../../../reference/sql/functions/search/tokenizers/generate-ngrams.md), [`split_text_csv`](../../../reference/sql/functions/search/tokenizers/split-text-csv.md), [`split_text_icu`](../../../reference/sql/functions/search/tokenizers/split-text-icu.md), … [templates](../../../search/text-analysis.md) |
| [Token filters](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-tokenfilters.html) (lowercase / stemming / stopwords) | ✅ | [`split_text`](../../../reference/sql/functions/search/tokenizers/split-text.md) template options + [`stem_words`](../../../reference/sql/functions/search/tokenizers/stem-words.md) / [`remove_stopwords`](../../../reference/sql/functions/search/tokenizers/remove-stopwords.md) templates |
| [Accent folding](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-asciifolding-tokenfilter.html) | ✅ | [`normalize_tokens(locale, accent := false)`](../../../reference/sql/functions/search/tokenizers/normalize-tokens.md) |
| [n-gram](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-ngram-tokenizer.html) / [edge n-gram](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-edgengram-tokenizer.html) | ✅ | [`generate_ngrams`](../../../reference/sql/functions/search/tokenizers/generate-ngrams.md) (`mode = 'only_prefix'` for edge n-grams), [`generate_sparse_ngrams`](../../../reference/sql/functions/search/tokenizers/generate-sparse-ngrams.md) |
| [Shingles](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-shingle-tokenfilter.html) | ✅ | [`generate_shingles`](../../../reference/sql/functions/search/tokenizers/generate-shingles.md) wraps another template and emits word n-grams |
| [Synonyms](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-synonym-tokenfilter.html) | ✅ | [`expand_solr_synonyms`](../../../reference/sql/functions/search/tokenizers/expand-solr-synonyms.md), [`expand_wordnet_synonyms`](../../../reference/sql/functions/search/tokenizers/expand-wordnet-synonyms.md) |
| [Custom analyzers](https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-custom-analyzer.html) | ✅ | compose templates with [`pipeline`](../../../reference/sql/statements/create-text-search-dictionary/pipeline.md) |
| [Separate search analyzer](https://www.elastic.co/guide/en/elasticsearch/reference/current/specify-analyzer.html) | ✅ | Symmetric by default; override per query with [`ts_tokenize(text, 'dict')`](../../../reference/sql/functions/search/full-text.md#ts_tokenize) or `'text'::tokenize('dict')` |

## Scoring and relevance

| Elasticsearch | SereneDB | Notes |
|---|:---:|---|
| [BM25](https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-similarity.html) | ✅ | [`BM25(idx.tableoid)`](../../../reference/sql/functions/search/scoring.md#bm25) ([Ranking](../../../search/relevance.md)) |
| Other scorers | ✅ | [`TFIDF`](../../../reference/sql/functions/search/scoring.md#tfidf), [`lm_jm`](../../../reference/sql/functions/search/scoring.md#lm_jm), [`lm_dirichlet`](../../../reference/sql/functions/search/scoring.md#lm_dirichlet), [`dfi`](../../../reference/sql/functions/search/scoring.md#dfi), [more](../../../reference/sql/functions/search/scoring.md#scorers) |
| [`boosting`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-boosting-query.html) / boost | ✅ | [`^` operator](../../../reference/sql/functions/search/full-text.md#a--factor-boost) ([Relevance Tuning](../../../search/recipes/ranking/relevance-tuning.md)) |
| [`function_score`](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-function-score-query.html) | ✅ | compose the scorer in SQL arithmetic, e.g. [`BM25(...) * 2`](../../../reference/sql/functions/search/scoring.md#bm25) |
| Top-K acceleration | ✅ | [`optimize_top_k`](../../../search/relevance.md#top-k-queries-and-wand-pruning) (WAND) |
| [Reciprocal Rank Fusion](https://www.elastic.co/guide/en/elasticsearch/reference/current/rrf.html) | ✅ | [Hybrid Search](../../../search/hybrid-search.md) + [RRF](../../../search/recipes/ranking/reciprocal-rank-fusion.md) |

## Highlighting

| Elasticsearch | SereneDB | Notes |
|---|:---:|---|
| [Snippets / fragments](https://www.elastic.co/guide/en/elasticsearch/reference/current/highlighting.html) | ✅ | [`ts_highlight`](../../../reference/sql/functions/search/highlighting.md) |
| [Custom tags](https://www.elastic.co/guide/en/elasticsearch/reference/current/highlighting.html#specify-highlight-tags) | ✅ | [`StartSel` / `StopSel`](../../../reference/sql/functions/search/highlighting.md) |
| Match offsets | ✅ | [`ts_offsets`](../../../reference/sql/functions/search/highlighting.md) |

## Suggesters

Elasticsearch suggesters read a field's terms to complete and correct what a user types. SereneDB serves the same from the inverted index dictionary with the [`ts_dict_*`](../../../reference/sql/functions/search/term-dictionary.md) aggregates, so there is no separate suggester structure to build or keep in sync. You query the dictionary directly and rank however you like.

| Elasticsearch | SereneDB | Notes |
|---|:---:|---|
| [`completion` suggester](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/search-suggesters#completion-suggester) | ✅ | prefix match over the dictionary, ranked by document frequency; `fuzzy` is [`ts_levenshtein`](../../../reference/sql/functions/search/full-text.md#ts_levenshtein) with `starts_with := true` ([Autocomplete](../../../search/recipes/results/autocomplete.md)) |
| [`term` suggester](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/search-suggesters#term-suggester) | ✅ | [`ts_levenshtein`](../../../reference/sql/functions/search/full-text.md#ts_levenshtein) over the dictionary, ranked by [`ts_dict_score`](../../../reference/sql/functions/search/term-dictionary.md) ([Spell Correction](../../../search/recipes/matching/spell-correction.md)) |
| [`phrase` suggester](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/search-suggesters#phrase-suggester) | ⚠️ | correct each term with [`ts_levenshtein`](../../../reference/sql/functions/search/full-text.md#ts_levenshtein); no whole-phrase language model ([Spell Correction](../../../search/recipes/matching/spell-correction.md)) |
| [context suggester](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/search-suggesters#context-suggester) | ✅ | autocomplete with a `WHERE` filter on another indexed column |

## Vector and geospatial

| Elasticsearch | SereneDB | Notes |
|---|:---:|---|
| [Dense vector / kNN](https://www.elastic.co/guide/en/elasticsearch/reference/current/knn-search.html) | ✅ | [Vector Search](../../../search/vector-search.md): [HNSW](../../../search/vector-search.md#hnsw) (`hnsw (...)`) or IVF (`ivf (...)`) indexes |
| [Geo queries](https://www.elastic.co/guide/en/elasticsearch/reference/current/geo-queries.html) | ✅ | [Geospatial Search](../../../search/geospatial-search.md) (`ST_*`) |

## Aggregations

This is where SereneDB's SQL model shines: every Elasticsearch aggregation maps to a SQL construct, run in the **same query** as the search filter. Elasticsearch's three families map as follows.

### Bucket aggregations

Bucket aggregations group documents into buckets — SereneDB's [`GROUP BY`](../../../reference/sql/select/index.md) clause:

| Elasticsearch | SereneDB |
| :--- | :--- |
| [`terms`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-terms-aggregation.html) / [`multi_terms`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-multi-terms-aggregation.html) | [`GROUP BY`](../../../reference/sql/select/index.md) `col` (one or more columns) |
| [`histogram`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-histogram-aggregation.html) | [`GROUP BY`](../../../reference/sql/select/index.md) `width_bucket(col, …)` |
| [`date_histogram`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-datehistogram-aggregation.html) | [`GROUP BY`](../../../reference/sql/select/index.md) [`date_trunc('month', col)`](../../../reference/sql/functions/date-and-time.md#date_truncpart-timestamp) |
| [`range`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-range-aggregation.html) / [`date_range`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-daterange-aggregation.html) / [`ip_range`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-iprange-aggregation.html) | [`GROUP BY`](../../../reference/sql/select/index.md) [`CASE …`](../../../reference/sql/expressions/conditional.md) |
| [`filter`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-filter-aggregation.html) | [`WHERE …`](../../../reference/sql/select/index.md) |
| [`filters`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-filters-aggregation.html) | `count(*)` with a [`FILTER` clause](../../../reference/sql/select/index.md) per branch |
| [`missing`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-missing-aggregation.html) | [`WHERE`](../../../reference/sql/select/index.md) `col IS NULL` |
| [`rare_terms`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-rare-terms-aggregation.html) | [`GROUP BY`](../../../reference/sql/select/index.md) `col` with [`HAVING count(*) <= n`](../../../reference/sql/select/index.md) |
| [`nested`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-nested-aggregation.html) | [`UNNEST`](../../../reference/sql/select/unnest.md) / [`LATERAL`](../../../reference/sql/select/joins.md) |

### Metric aggregations

Metric aggregations compute a value over each bucket — SereneDB's [aggregate functions](../../../reference/sql/functions/aggregates.md):

| Elasticsearch | SereneDB |
| :--- | :--- |
| [`avg`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-avg-aggregation.html) / [`sum`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-sum-aggregation.html) / [`min`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-min-aggregation.html) / [`max`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-max-aggregation.html) / [`value_count`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-valuecount-aggregation.html) | [`avg` / `sum` / `min` / `max` / `count`](../../../reference/sql/functions/aggregates.md) |
| [`stats`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-stats-aggregation.html) / [`extended_stats`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-extendedstats-aggregation.html) | those together (+ [`stddev` / `variance`](../../../reference/sql/functions/aggregates.md)) |
| [`cardinality`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-cardinality-aggregation.html) | [`approx_count_distinct(col)`](../../../reference/sql/functions/aggregates.md) (or `count(DISTINCT col)`) |
| [`percentiles`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-percentile-aggregation.html) | [`quantile_cont(col, p)`](../../../reference/sql/functions/aggregates.md) |
| [`percentile_ranks`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-percentile-rank-aggregation.html) | `count(*)` [`FILTER (WHERE col <= v)`](../../../reference/sql/select/index.md) `/ count(*)` |
| [`weighted_avg`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-weight-avg-aggregation.html) | [`sum(w*x) / sum(w)`](../../../reference/sql/functions/aggregates.md) |
| [`top_hits`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-metrics-top-hits-aggregation.html) | [`DISTINCT ON`](../../../reference/sql/select/index.md) / windowed [`row_number()`](../../../reference/sql/functions/window.md) |

### Pipeline aggregations

Pipeline aggregations post-process the output of other aggregations — SereneDB's [window functions](../../../reference/sql/select/window-and-qualify.md):

| Elasticsearch | SereneDB |
| :--- | :--- |
| [`cumulative_sum`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-pipeline-cumulative-sum-aggregation.html) | [`sum(x) OVER (ORDER BY …)`](../../../reference/sql/functions/window.md) |
| [`derivative`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-pipeline-derivative-aggregation.html) / [`serial_diff`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-pipeline-serialdiff-aggregation.html) | `x - ` [`lag(x) OVER (…)`](../../../reference/sql/functions/window.md) |
| [`moving_fn`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-pipeline-movfn-aggregation.html) | [`avg(x) OVER (… ROWS BETWEEN …)`](../../../reference/sql/functions/window.md) |
| [`bucket_script`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-pipeline-bucket-script-aggregation.html) | arithmetic over aggregated columns |
| [`bucket_selector`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-pipeline-bucket-selector-aggregation.html) | [`HAVING`](../../../reference/sql/select/index.md) |
| [`bucket_sort`](https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-pipeline-bucket-sort-aggregation.html) | [`ORDER BY`](../../../reference/sql/select/index.md) `… ` [`LIMIT`](../../../reference/sql/select/index.md) |

Aggregates run **over the inverted index itself** — `GROUP BY` and aggregate functions over [`INCLUDE`d](../../../search/what-to-index.md#indexed-vs-included-columns) columns are answered without materializing the base table, so `INCLUDE` the columns you frequently aggregate. On an indexed keyword column a `terms` aggregation, a count grouped by the column, reads the [term dictionary](../../../reference/sql/functions/search/term-dictionary.md) directly, so facet counts cost a dictionary walk rather than a scan; see [Faceted Search](../../../search/facets.md). The query below filters with `@@` and buckets the matches by category in one statement — the Elasticsearch equivalent of a `terms` aggregation inside a query:

<SqlLogicTest id="get-started/migration/elasticsearch/example_001" />

## Index management and operations

| Elasticsearch | SereneDB | Notes |
|---|:---:|---|
| [Create / delete index](https://www.elastic.co/guide/en/elasticsearch/reference/current/indices-create-index.html) | ✅ | [`CREATE INDEX … USING inverted`](../../../reference/sql/statements/create-index.md) / [`DROP INDEX`](../../../reference/sql/statements/drop.md) |
| [Reindex](https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-reindex.html) | ✅ | [`REINDEX INDEX`](../../../search/views.md#refreshing-the-index) for indexes over views, files and lakes; an index on a table follows its writes |
| [Refresh](https://www.elastic.co/guide/en/elasticsearch/reference/current/indices-refresh.html) | ✅ | Not needed: a search through an index on a table finds every row committed before its snapshot was taken ([Maintenance](../../../search/visibility-and-maintenance.md#visibility)) |
| [Force merge](https://www.elastic.co/guide/en/elasticsearch/reference/current/indices-forcemerge.html) | ✅ | [`VACUUM (COMPACT_TABLE)`](../../../reference/sql/statements/vacuum.md) |
| [Aliases](https://www.elastic.co/guide/en/elasticsearch/reference/current/aliases.html) | ✅ | Use a [view](../../../reference/sql/statements/create-view.md) |
| [Pagination](https://www.elastic.co/guide/en/elasticsearch/reference/current/paginate-search-results.html) (`from`/`size`, `search_after`) | ✅ | [`LIMIT` / `OFFSET`](../../../reference/sql/select/index.md), keyset pagination |

## See also

- [Elasticsearch bool query in SQL](./bool-query.md): `must`, `filter`, `must_not` and `should` through the Elasticsearch API and in SQL
- [Inverted Index](../../../search/index.md) · [Text Analysis](../../../search/text-analysis.md) · [Full-Text Search](../../../search/full-text-search.md) · [Ranking](../../../search/relevance.md)
- [Vector Search](../../../search/vector-search.md) · [Hybrid Search](../../../search/hybrid-search.md) · [Geospatial Search](../../../search/geospatial-search.md)
- [Search cookbook](../../../search/recipes/index.md)
