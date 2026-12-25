---
redirect_from:
    - /docs/cookbook/search/synonyms
title: "Synonyms in full-text search"
sidebar_label: Synonyms
description: "Add synonyms to full-text search: define synonym groups and one-way rewrites in a text search dictionary, or match words by WordNet sense."
sidebar_position: 7
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Synonyms in full-text search

Shoppers and your catalog rarely use the same word. Someone types "telly", the product says "television" and nothing matches. A synonym dictionary closes that gap: you declare the words that mean the same thing and SereneDB expands them at analysis time, on both the indexed text and the query, so either side finds the other.

Synonyms are a step in a [text search dictionary](../../../reference/sql/statements/create-text-search-dictionary/index.md). You wrap a tokenizer and a synonym filter in a [`pipeline`](../../../reference/sql/statements/create-text-search-dictionary/pipeline.md): the tokenizer lowercases and splits the text, then the synonym step rewrites the tokens. There are two filters. [`expand_solr_synonyms`](../../../reference/sql/functions/search/tokenizers/expand-solr-synonyms.md) takes a map you write by hand and keeps the surface words, and [`expand_wordnet_synonyms`](../../../reference/sql/functions/search/tokenizers/expand-wordnet-synonyms.md) normalizes words to a shared sense from the WordNet database. Most of this recipe uses solr; the last section shows WordNet.

Four products sit in a catalog indexed on `name`, behind a dictionary that treats `tv`, `television` and `telly` as one word and files every `laptop` under `notebook`.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="search/recipes/matching/synonyms/setup" />

</details>

## Find the word the shopper did not type

The catalog never says "telly", but the query does. Expansion runs on the indexed text too, so the tv and television rows both carry "telly" and the search lands.

<SqlLogicTest id="search/recipes/matching/synonyms/example_001" />

## It works both ways

A comma group is symmetric, so it does not matter which member is in the document and which is in the query. Searching "tv" finds the row that says "television" just as well.

<SqlLogicTest id="search/recipes/matching/synonyms/example_002" />

## Rewrite one word onto another

Use `laptop => notebook` when you want a one-way rewrite rather than a group. Every "laptop" is filed as "notebook" so a search for "notebook" finds it, without dragging unrelated notebook senses back onto laptops.

<SqlLogicTest id="search/recipes/matching/synonyms/example_003" />

## See what a word expands to

`ts_lexize` runs a single value through the dictionary so you can see the expansion the index and the query both get. A two-way group returns every member, a one-way rule returns the target.

<SqlLogicTest id="search/recipes/matching/synonyms/example_004" />

## Normalize to a shared sense with WordNet

The [`expand_wordnet_synonyms`](../../../reference/sql/functions/search/tokenizers/expand-wordnet-synonyms.md) filter takes a different tack. Instead of adding synonyms to the surface word it replaces each word with the numeric id of its WordNet sense, so words that mean the same thing collapse to one term and match each other. Here "couch", "sofa" and "divan" share a sense, so any of them finds all three.

<SqlLogicTest id="search/recipes/matching/synonyms/example_005" />

WordNet only knows the words in its map. A word with no sense passes through unchanged, so `ts_lexize` returns the word itself and it stays searchable as written; only the words the map knows meet their synonyms. Load the full WordNet database when you want broad coverage, or reach for solr when you would rather hand-write a few groups.

<SqlLogicTest id="search/recipes/matching/synonyms/example_006" />

## See also

- [solr_synonyms](../../../reference/sql/functions/search/tokenizers/expand-solr-synonyms.md): the full synonym map syntax, groups and one-way rules
- [wordnet_synonyms](../../../reference/sql/functions/search/tokenizers/expand-wordnet-synonyms.md): the WordNet record format and sense normalization
- [pipeline](../../../reference/sql/statements/create-text-search-dictionary/pipeline.md): chaining a tokenizer with the synonym filter
- [Case-Sensitivity and Diacritics](./case-and-diacritics.md): the tokenizer step that normalizes text before synonyms apply
