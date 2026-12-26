---
redirect_from:
    - /docs/cookbook/search/phrase-and-proximity-search
title: Phrase and Proximity Search
description: "Phrase search in SQL with ts_phrase, plus proximity search that allows words in between or out of order with slop, combined with filters and aggregates."
sidebar_position: 5
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Phrase and Proximity Search

Search for tokens appearing in a specific order. This allows matching partial or full sentences within indexed text, and — with [slop](#proximity-search-with-slop) — sentences whose wording drifts from the query. Phrases are fastest with `POSITION = true` in the dictionary; without it they need the column's text in the index (see [Phrases without positions](../../full-text-search.md#phrases-without-positions)).

See [Setup](../index.md#setup) for the shared dataset used in all examples.

## Basic phrase search

Use the `@@` operator with `ts_phrase` to find documents containing tokens in sequence:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_001" />

Both documents contain the phrase "biggest blockbuster" in their descriptions.

## Multi-word phrases

Search for longer sequences:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_002" />

## Combining phrase conditions with AND

Find documents matching multiple phrases:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_003" />

## Combining phrase conditions with OR

Find documents matching any of several phrases:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_004" />

## Phrase search across columns

Search different columns in the same query:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_005" />

## Combine with exact matching

Use phrase search together with term operations:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_006" />

## Proximity search with slop

An exact phrase is brittle: it fails on the words a writer put *between* the ones a searcher typed. Nobody searching for "group children" wants to miss "a group **of** children". Pass `slop := N` to buy the phrase a budget of `N` position moves:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_010" />

Nothing — the tokens are not adjacent. With one unit of slop, the intervening `of` is affordable:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_011" />

`slop` is an edit budget for phrases, playing the role [Levenshtein distance](./fuzzy-search.md#levenshtein-matching-with-ts_levenshtein) plays for a single word — except the only edit it can buy is *moving* a term, never substituting or dropping one. Line the query up with the document and note how far each token had to move: slop is the difference between the largest and the smallest of those moves, one figure for the whole phrase rather than a sum per token. When the tokens stay in order that is simply the number of words wedged between them, and `slop := 0` is an exact phrase, identical to omitting it. Every token you type must still appear in the document, so no amount of slop rescues a misspelled word — that is [`ts_levenshtein`](./fuzzy-search.md)'s job, and the two compose.

### Widening the window

Raise the budget and more distant co-occurrences come into range. "Zion falls to the machine army" needs three units:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_012" />

At five, "Zion defends itself against the massive machine invasion" joins it:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_013" />

That is the whole tuning trade-off. A low budget keeps the phrase tight and precise; a high one drifts toward "these words appear near each other", and eventually toward a plain AND of the terms.

### Matching words out of order

A budget of 2 also pays for one swap of an adjacent pair, so a phrase can match text that reverses it. Searching "spacecraft alien" finds the film that says "alien spacecraft":

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_014" />

Reordering is strictly more expensive than insertion: one intervening word costs 1, one transposition costs 2, whether the swapped pair stands alone or sits inside a longer phrase. If word order matters to you, keep `slop` at `0` or `1`.

### Other spellings

`::slop(N)` applies the same budget as a modifier on an existing phrase — useful when the phrase comes from somewhere you would rather not edit, such as [`phraseto_tsquery`](../../../reference/sql/functions/search/full-text.md#phraseto_tsquery) or a stored query string:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_015" />

Lucene's `"..."~N` proximity syntax also carries through [`to_tsquery`](../../../reference/sql/functions/search/full-text.md#to_tsquery), which matters when you are porting queries from Elasticsearch:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_016" />

The two spellings are mutually exclusive — combining `slop := N` with `::slop(N)` on one phrase is an error rather than a silently chosen winner.

### Slop and explicit gaps

`slop` composes with the gap arguments, and this is the one case where its meaning needs care: the budget counts deviation from the gap you *declared*, not from adjacency. Here `group`, gap `1`, `children` declares "exactly one token between", which "a group of children" satisfies outright, so a zero budget suffices:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_017" />

Raising the budget to `1` would then admit anything one step off that declaration — adjacent tokens, or two tokens apart. Interval gaps are the exception: `[min, max]` already expresses a range, so pairing it with `slop` is rejected rather than compounded.

[Phrases with gaps, intervals and slop](https://serenedb.com/blog/phrases-gaps-intervals-slop) explains how the positional index answers each of these forms and what each check costs inside a document.

## Combine with analytics

The power of SereneDB: search and aggregate in a single query:

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_007" />

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_008" />

## How phrase search works

1. The query text goes through the **same dictionary** as the indexed data
2. The resulting tokens must appear in the **same order** and at **consecutive positions** in the document -- unless a gap or [slop](#proximity-search-with-slop) budget loosens one or both of those requirements
3. Because both sides use the same normalization (case, stemming, accents), matching is consistent

For example, with `basic_dict` (`CASE = 'lower'`, `ACCENT = false`):

<SqlLogicTest id="search/recipes/matching/phrases-and-proximity/example_009" />

## See also

- [Case-Sensitivity and Diacritics](./case-and-diacritics.md) — how normalization affects phrase matching
- [Exact Value Matching](./exact-values.md) — single-token matching
- [BM25 vs TF-IDF](../../bm25-vs-tf-idf.md) — ordering results by relevance
