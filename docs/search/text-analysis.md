---
redirect_from:
    - /docs/sql/indexes/inverted/text-analysis
title: Text Analysis
description: "Set how text is split into tokens and normalized with a text search dictionary: stemming, stop words and accent folding. Preview tokens with ts_lexize."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

**Text analysis** turns the free-form text of a column into the sequence of **tokens** that an [inverted index](./index.md) actually stores and searches. Getting analysis right is what lets a search for `running shoes` find a document that says `Run faster in our Shoes!` — the surface forms differ, but they analyze to the same tokens.

Analysis in SereneDB is configured entirely through a [**text search dictionary**](../reference/sql/statements/create-text-search-dictionary/index.md) attached to a column. A dictionary is assembled from **templates**: some templates *tokenize* (split text into tokens), others *normalize* (lowercase, fold accents, stem, drop stop words), and the `pipeline` template *composes* them. There is no separate "token filter" object — every stage is a template.

<DocCallout type="tip">

**Token vs. term.** A *token* is produced during analysis and carries metadata (its position, byte offsets). A *term* is the normalized value that actually lands in the index. Tokens are what the pipeline transforms; terms are what you match against.

</DocCallout>

## The same analysis at index time and query time

The single most important rule: **a column's dictionary is applied both when the column is indexed and when a query runs against it.** The data and the query pass through the identical pipeline, so their tokens line up.

```mermaid
flowchart TB
    subgraph idx["Index time"]
        d["'Quick BROWN Fox'"] --> da["dictionary"] --> dt["quick · brown · fox"] --> store[("index terms")]
    end
    subgraph qry["Query time"]
        q["query 'FOX'"] --> qa["same dictionary"] --> qt["fox"]
    end
    qt -->|matches term| store
```

Without analysis, a literal comparison of the query `FOX` against the stored text `Quick BROWN Fox` would not match. After analysis both sides reduce to the token `fox`, and the lookup succeeds. You can preview exactly how a dictionary tokenizes any string with [`ts_lexize`](../reference/sql/functions/search/full-text.md#utility-functions) — use it whenever you are tuning a dictionary:

<SqlLogicTest id="search/text-analysis/example_001" />

:::tip Overriding the query-time analyzer

Symmetry is the default, not a hard rule. To analyze a query string with a *different* dictionary than the column's — Elasticsearch's [`search_analyzer`](https://www.elastic.co/guide/en/elasticsearch/reference/current/specify-analyzer.html) — wrap it in [`ts_tokenize(text, 'dict')`](../reference/sql/functions/search/full-text.md#ts_tokenize) or the `'text'::tokenize('dict')` cast. A common use is forcing exact matching against an otherwise-stemmed column with `'…'::tokenize('keyword')`.

:::

## Tokenizing templates

The tokenizing template decides how text is split. The most common is [`split_text`](../reference/sql/functions/search/tokenizers/split-text.md), which splits on word boundaries (shown above). Others target specific needs:

A **verbatim** column — the `keyword` template, or simply a column with *no* dictionary — emits the whole value as a single token, giving exact, case-sensitive matching for ids, codes and categories. The [Exact Value Matching recipe](./recipes/matching/exact-values.md) queries such columns with single values, alternatives and negation:

<SqlLogicTest id="search/text-analysis/example_002" />

The `generate_ngrams` template emits overlapping character n-grams, which power substring and fuzzy matching:

<SqlLogicTest id="search/text-analysis/example_003" />

Further tokenizing templates — `generate_sparse_ngrams`, `split_text_csv` / `split_by_delimiters`, `split_text_icu`, `split_by_non_alpha`, [`split_by_pattern`](../reference/sql/functions/search/tokenizers/split-by-pattern.md) for regular-expression splitting and extraction, `expand_path`, `generate_wildcard_ngrams`, `generate_shingles`, `sql` — are listed in the [`CREATE TEXT SEARCH DICTIONARY` reference](../reference/sql/statements/create-text-search-dictionary/index.md). For HTML input, put [`strip_html`](../reference/sql/functions/search/tokenizers/strip-html.md) in front of the tokenizer, as in `strip_html() | split_text(case := 'lower')`: it drops the markup and keeps offsets pointing into the original value.

## Normalization

Normalization rewrites tokens so that equivalent forms collapse together. Each normalizer is a stage chained after the `split_text` split:

**Stemming** reduces words to a root form, improving recall by matching different inflections:

<SqlLogicTest id="search/text-analysis/example_004" />

**Stop words** drop high-frequency words that carry little meaning:

<SqlLogicTest id="search/text-analysis/example_005" />

**Token filtering** drops tokens outside a range of lengths, such as one-letter words or long hashes, or tokens an SQL lambda rejects, with [`filter_tokens`](../reference/sql/functions/search/tokenizers/filter-tokens.md): `split_text() | filter_tokens(lambda x: x NOT LIKE 'http%', min_length := 2, max_length := 40)`.

**Accent folding** maps accented characters to their ASCII base so `café` matches `cafe`. It is the `normalize_tokens` stage's job — `normalize_tokens('en_US.UTF-8', accent := false)` folds accents away, and without that stage they are preserved:

<SqlLogicTest id="search/text-analysis/example_006" />

Case folding (`split_text(case := 'lower')`) is applied in every example above. The [Case-Sensitivity and Diacritics recipe](./recipes/matching/case-and-diacritics.md) shows case- and accent-sensitive and insensitive search side by side, and the dictionaries behind each. [`collate_tokens`](../reference/sql/functions/search/tokenizers/collate-tokens.md) is the other normalizing stage, producing sort keys for a locale.

**Locale-aware analysis.** The [`collate_tokens`](../reference/sql/functions/search/tokenizers/collate-tokens.md) and [`normalize_tokens`](../reference/sql/functions/search/tokenizers/normalize-tokens.md) templates take a `locale`, so sorting and equality follow a language's rules rather than raw byte order — German `de`, for example, sorts `ä` next to `a`. A `collate_tokens` dictionary turns each value into one locale-ordered key, which is ideal for [range queries](./full-text-search.md#range-queries) and exact ordering on a column. The collations of `collate_tokens` are those of the SQL [`COLLATE` clause](../reference/sql/expressions/collations.md).

## Composing with `pipeline`

A chain of stages joined with `|` is a `pipeline`: each stage re-analyzes the tokens of the one before it. Here a `split_text_csv` tokenizer splits on commas, then a `normalize_tokens` stage lowercases each token:

<SqlLogicTest id="search/text-analysis/example_007" />

## Token positions and feature flags

By default the index records only which terms appear in which rows. Some query and ranking features need extra per-token information, enabled with **feature flags** on the dictionary. An indexed column takes the flags of its dictionary, so columns that need different flags use different dictionaries:

| Flag | Records | Needed for |
|---|---|---|
| `frequency` | how often each term occurs | [relevance scoring](./relevance.md) by how often terms occur; without it every match of a term scores the same |
| `position` | each token's ordinal position | [phrase and proximity](./full-text-search.md#phrase-search) queries answered by the index alone ([without it](./full-text-search.md#phrases-without-positions), they need the column's text in the index) |
| `offset` | each token's byte offsets in the source value | [highlighting](./full-text-search.md#highlighting) from stored offsets; without it they are recomputed for each matching row |
| `norm` | a length-normalization factor | scorers that weigh a row's length, such as `BM25` with `b` above 0: without it they score long and short rows alike |

The flags have dependencies: `position` and `norm` require `frequency`, and `offset` requires `frequency` and `position`. Positions are what let phrase search distinguish `quick brown fox` from `fox brown quick` — the tokens are the same, but their positions differ:

```mermaid
flowchart LR
    p0["pos 1<br/>quick"] --> p1["pos 2<br/>brown"] --> p2["pos 3<br/>fox"]
```

Enable only the flags your queries need — each one enlarges the index.

<DocCallout type="tip">

**Analyzed vs. verbatim (term-level).** A column with a dictionary is *analyzed* — matching is token-based and tolerant of form. A verbatim column is *not analyzed* — matching is exact. This mirrors the full-text vs. term-level distinction in other search engines: use analyzed columns for natural language, verbatim columns for exact values.

</DocCallout>

## See also

- [`CREATE TEXT SEARCH DICTIONARY`](../reference/sql/statements/create-text-search-dictionary/index.md) — every template and option
- [Inverted Index](./index.md) — operator classes and how dictionaries attach to columns
- [Full-Text Search](./full-text-search.md) · [Ranking](./relevance.md)
- [Stemming and Stopwords](./recipes/matching/stemming-and-stopwords.md) — set both in a dictionary and check the result with `ts_lexize`
- [Full-Text Search Functions](../reference/sql/functions/search/full-text.md) — `ts_lexize` and the query functions
