---
title: Move PostgreSQL full-text search to SereneDB
sidebar_label: PostgreSQL full-text search
description: "Replace tsvector columns, GIN indexes and ts_rank with an inverted index and BM25. Map each PostgreSQL function, copy the table and compare the results."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

PostgreSQL full-text search uses a `tsvector` column and a GIN index. In SereneDB, one [inverted index](../../search/index.md) on the text columns replaces both. Queries keep the `@@` operator and functions such as `websearch_to_tsquery`, and BM25 ranks the results. Your application keeps its [PostgreSQL driver](../../integrations/index.md).

This guide moves one table, which looks like this in PostgreSQL:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search_pgscan/postgresql" />

[Postgres full-text search](https://serenedb.com/use-cases/postgres-full-text-search) shows how the results and the speed of both systems compare.

## What replaces each PostgreSQL feature

| PostgreSQL | SereneDB |
|---|---|
| `tsvector` column, `to_tsvector` | A text column in an inverted index |
| GIN or GiST index | [`CREATE INDEX ... USING inverted`](../../reference/sql/statements/create-index.md) |
| Text search configuration | [Text search dictionary](../../reference/sql/statements/create-text-search-dictionary/index.md) |
| `websearch_to_tsquery('english', q)` | [`websearch_to_tsquery(q)`](../../reference/sql/functions/search/full-text.md#websearch_to_tsquery) |
| `plainto_tsquery('english', q)` | [`plainto_tsquery(q)`](../../reference/sql/functions/search/full-text.md#plainto_tsquery) |
| `phraseto_tsquery('english', q)` | [`phraseto_tsquery(q)`](../../reference/sql/functions/search/full-text.md#phraseto_tsquery) |
| `to_tsquery('english', 'a & b')` | [`to_tsquery('a AND b')`](../../reference/sql/functions/search/full-text.md#to_tsquery) |
| `ts_rank`, `ts_rank_cd` | [`BM25`](../../reference/sql/functions/search/scoring.md#bm25) |
| `setweight` | A [boost](../../reference/sql/functions/search/full-text.md#a--factor-boost) in the query |
| `ts_headline` | [`ts_highlight`](../../reference/sql/functions/search/highlighting.md#ts_highlight) |
| `ts_stat` | [`ts_dict_agg`](../../reference/sql/functions/search/term-dictionary.md#ts_dict_agg) and related functions |
| `ts_debug`, `ts_lexize` | [`ts_lexize`](../../reference/sql/functions/search/full-text.md#ts_lexize) with a dictionary and a text |
| `pg_trgm` extension | [An n-gram dictionary](#replace-pg_trgm) |

## Find the columns and indexes to move

Run these queries in PostgreSQL. The first lists the `tsvector` columns with the expression that fills each one, the second lists the GIN and GiST indexes:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search_pgscan/inventory" />

The expression names the text columns, their configuration and their weights. If it is empty, a trigger or the application fills the column.

An index with `gin_trgm_ops` or `gist_trgm_ops` serves `LIKE` and similarity searches, see [Replace pg_trgm](#replace-pg_trgm). GIN indexes on arrays and `jsonb` have nothing to do with text search.

## Copy the table to SereneDB

Create the table without the `tsvector` column. The generated column `search` joins the text columns, so one query can find a word in the title and another in the body:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/table" />

[Attach the PostgreSQL database](../../integrations/databases/postgresql.md#attach-a-database) and copy the rows:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search_pgscan/copy" />

The queries on this page use these five rows:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/rows" />

Three other ways fit a PostgreSQL database that stays in use:

- **Keep both tables in sync:** [subscribe to a publication](../../integrations/databases/postgresql.md#subscribe-to-a-postgresql-publication). Publish the text columns without the `tsvector` column: `CREATE PUBLICATION articles_pub FOR TABLE articles (id, title, body)`.
- **Keep the queries in PostgreSQL:** its [extension `pg_serenedb`](../../integrations/databases/pg-serenedb.md#search) runs them in SereneDB on such a copy.
- **Leave the rows in PostgreSQL:** [index a view over the attached table](../../search/files-and-data-lakes.md#external-databases).

## Recreate the `english` configuration

A dictionary turns a text into the words to index, as a text search configuration does. This one works like PostgreSQL's `english`: it lowercases the words, drops the same 127 stop words and stems the rest.

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/dictionary" />

`WITH` lists what the index stores for ranking and phrases, see [feature flags](../../search/text-analysis.md#token-positions-and-feature-flags). To see the words a dictionary produces, call `ts_lexize`:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/lexize" />

Other configurations map to these dictionaries:

| PostgreSQL | SereneDB |
|---|---|
| `simple` | `split_text(case := 'lower')` |
| Another language, such as `german` | The dictionary above with [`stem_words('de')`](../../reference/sql/functions/search/tokenizers/stem-words.md) and that language's stop words |
| A stop word file | [`remove_stopwords(stopwords_path := '...')`](../../reference/sql/functions/search/tokenizers/remove-stopwords.md) |
| `unaccent` | [`normalize_tokens('en', accent := false)`](../../reference/sql/functions/search/tokenizers/normalize-tokens.md) |
| A `synonym` dictionary | [`expand_solr_synonyms`](../../reference/sql/functions/search/tokenizers/expand-solr-synonyms.md) |

## Create the inverted index

Name the dictionary after each text column:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/index" />

A column without a dictionary, such as `id`, is indexed as it is, so filters on it use the index too. Every write to the table updates the index, and no trigger is needed.

## Rewrite the search queries

Remove the configuration name from the query function and replace `ts_rank` with `BM25`:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/search" />

Write the query function in the `WHERE` clause, with a constant or a parameter as its text. A query that comes from the `FROM` clause or from a table column raises an error.

For text that users type, `plainto_tsquery` is the safer choice. `websearch_to_tsquery` finds nothing when one of the words is a stop word or a lone sign such as `&`, which PostgreSQL skips.

### Replace `to_tsquery` operators

`to_tsquery` in SereneDB takes words and quotes in place of PostgreSQL's operators:

| PostgreSQL | SereneDB |
|---|---|
| `backup & restore` | `backup AND restore` |
| `backup \| restore` | `backup OR restore` |
| `backup & !night` | `backup AND NOT night` |
| `resto:*` | `resto*` |
| `new <-> machine` | `"new machine"` |

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/to_tsquery" />

For a longer distance, such as `backup <2> night`, use [`##`](../../reference/sql/functions/search/full-text.md#a--b-phrase) with the number of words in between: `search @@ ('backup' ## 1 ## 'night')`.

### Replace `setweight` with boosts

In PostgreSQL, `ts_rank` multiplies a match by the weight of its label: 1.0 for `A`, 0.4 for `B`, 0.2 for `C` and 0.1 for `D`. In SereneDB, search the column on its own as well and boost that match with `^`. Here a match in the title gets the 2.5 to 1 ratio of `A` to `B`:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/boost" />

[Relevance Tuning](../../search/recipes/ranking/relevance-tuning.md) has more examples.

### Replace `ts_headline` with `ts_highlight`

`ts_offsets` finds the matches in a text, and `ts_highlight` marks them:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/highlight" />

The options `StartSel`, `StopSel`, `MaxWords`, `MaxFragments`, `FragmentDelimiter` and `HighlightAll` keep their names. `MinWords` and `ShortWord` raise an error, so remove them.

### Replace `ts_stat`

`ts_dict_agg` lists the words of an index, `ts_dict_count` the number of rows with each word, and `ts_dict_freq` how often it occurs:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/words" />

## Replace `pg_trgm`

An n-gram dictionary does the work of a trigram index. For `LIKE`, `ILIKE` and regular expressions, use `generate_wildcard_ngrams`:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/substring" />

For `similarity()` and the `%` operator, use `generate_ngrams` with [`ts_ngram`](../../reference/sql/functions/search/full-text.md#ts_ngram). Its second argument is the share of the searched text's n-grams that a value must contain:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search/similarity" />

`pg_trgm` computes similarity in another way, so choose the threshold again. [Fuzzy Search](../../search/recipes/matching/fuzzy-search.md) also covers typos in single words with `ts_levenshtein`.

A column can have several indexes. A query on the table uses the index created first, so name the index in `FROM` to choose another one.

## Compare the results with PostgreSQL

Run your most frequent searches in both systems. This query returns the rows that only PostgreSQL finds:

<SqlLogicTest id="get-started/migration/postgresql-full-text-search_pgscan/compare" />

Swap the two queries around `EXCEPT` to see the rows that only SereneDB finds.

## What differs from PostgreSQL

- **Order of the results:** BM25 gives a rare word more weight than a common one, and `ts_rank` doesn't. The same rows can come back in another order.
- **Stop words in phrases:** a removed stop word leaves no gap in SereneDB. The phrase `"test the restore"` also finds the text `test restore`, which PostgreSQL doesn't return.
- **Email addresses and URLs:** PostgreSQL keeps `bob@example.com` as one word. `split_text` splits it into `bob` and `example.com`, so a search for either part finds it too.
- **Functions on `tsvector` and `tsquery` values:** `ts_rewrite`, `numnode`, `strip` and others don't exist. [Text Search](../../reference/postgresql-compatibility/sql.md#text-search) in the compatibility tables lists them all.

## See also

- [Full-Text Search](../../search/full-text-search.md)
- [Ranking](../../search/relevance.md)
- [One Search Box](../../search/recipes/matching/one-search-box.md)
- [PostgreSQL integration](../../integrations/databases/postgresql.md)
