---
redirect_from:
    - /docs/sql/statements/create_text_search_dictionary/pipeline
title: "pipeline"
description: "Chain analyzer stages with the pipeline template in a text search dictionary: split text on a delimiter, then lowercase, stem or filter each piece."
split: headings
sidebar_position: 2
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './pipeline.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# pipeline

The `pipeline` template composes several analyzers into one dictionary, feeding the output of each step as the input to the next. This builds behavior no single template offers — for example, split a field on a delimiter and then apply full [`split_text`](../../functions/search/tokenizers/split-text.md) analysis (case folding, stemming, stopwords) to each resulting piece.

A pipeline is a chain: each `|` feeds the tokens of the stage on its left into the stage on its right, so `split_text_csv(',') | normalize_tokens(case := 'lower')` splits on commas and lowercases each piece. Stages run strictly in order, so a tokenizer that splits text must come before filters like [`remove_stopwords`](../../functions/search/tokenizers/remove-stopwords.md) or [`stem_words`](../../functions/search/tokenizers/stem-words.md) that refine the tokens it produces. Where [`union`](./union.md) runs members in parallel and merges their output, `pipeline` chains them so each stage transforms the previous stage's tokens.

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_007" />

A chain of one stage is that template alone, `(a | b) | c` is the same flat pipeline as `a | b | c`, and an SQL function call or a lambda joins the chain as a [`sql`](./sql.md) stage:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_008" />

## Stages

A stage may be any template, a [`union`](./union.md) list, or a bare dictionary name that runs a stored dictionary's analyzer, so `pipe_dict | remove_stopwords(['bar'])` appends a stage to a stored pipeline.

With exactly one stage the pipeline is unwrapped, so the dictionary tokenizes exactly like that template used on its own. A [`keyword`](./keyword.md) stage in any position after the first is dropped, because it passes its input through unchanged.

Each stage reads the terms of the stage before it, so a stage after one that emits binary terms works on bytes and its own terms are `BLOB` too. The steps that emit binary terms are [`collate_tokens`](../../functions/search/tokenizers/collate-tokens.md), [`encode_geopoint`](../../functions/search/tokenizers/encode-geopoint.md), [`encode_geojson`](../../functions/search/tokenizers/encode-geojson.md), [`generate_ngrams`](../../functions/search/tokenizers/generate-ngrams.md) with `INPUT_TYPE = 'binary'`, [`split_by_pattern`](../../functions/search/tokenizers/split-by-pattern.md) with a pattern that holds `\C`, [`split_text_csv`](../../functions/search/tokenizers/split-text-csv.md) with an empty delimiter, a [`sql`](./sql.md) step whose expression returns `BLOB` or `BLOB[]`, and a [`union`](./union.md) with such a member. A `sql` step after one of them takes `BLOB`, and the dictionary is refused when its expression does not accept `BLOB`.

One shape is rejected when the dictionary is created. It names the offending stage with a zero-based index that counts the stages left after dropped `keyword` stages:

- `pipeline: stage <i> produces a per-document store blob, which a pipeline cannot deliver` — a stage whose analyzer stores a per-document blob cannot sit in a chain. This rules out [`generate_wildcard_ngrams`](../../functions/search/tokenizers/generate-wildcard-ngrams.md) in any position and `encode_geojson` with a `coding` other than `source`.

The check runs only for a chain of two or more stages left after dropped `keyword` stages, since a single stage is unwrapped into the bare template.

The template supports the `FREQUENCY`, `POSITION` and `NORM` [feature flags](./index.md#feature-flags). `OFFSET` requires every stage to report offsets: one stage without offsets — [`sql`](./sql.md), [`generate_sparse_ngrams`](../../functions/search/tokenizers/generate-sparse-ngrams.md), [`union`](./union.md), [`encode_geopoint`](../../functions/search/tokenizers/encode-geopoint.md) or [`encode_geojson`](../../functions/search/tokenizers/encode-geojson.md) — makes `WITH (offset)` fail when the dictionary is created, with `Unsupported index features are specified: offset`.

## Tokenization

Step 1 consumes the raw value; every later step is called once per token the step before it produced, and what it emits replaces that token. A first step of [`split_text_csv`](../../functions/search/tokenizers/split-text-csv.md) on `,` splits `RED,Green,BLUE` into three tokens, then a [`normalize_tokens`](../../functions/search/tokenizers/normalize-tokens.md) second step lowercases each, giving `{red,green,blue}`. Swap the second step for [`split_text`](../../functions/search/tokenizers/split-text.md) with stemming and the same split feeds a stemmer, so `Cats,RUNNING` becomes `{cat,run}` — a split-then-analyze behavior no single template provides.

| Input | Steps | Tokens |
|---|---|---|
| `RED,Green,BLUE` | `split_text_csv(',') \| normalize_tokens(case := 'lower')` | `{red,green,blue}` |
| `Cats,RUNNING` | `split_text_csv(',') \| split_text(case := 'lower') \| stem_words('en_US.UTF-8')` | `{cat,run}` |

Split on commas, then lowercase each piece:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_005" />

Replace the second step with `split_text` analysis so each piece is also stemmed:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_006" />

Positions are consecutive and a dropped token leaves no hole: when a later step removes a token, such as a stop word, a position whose tokens are all removed disappears and the later positions close up, while tokens that shared a position with a removed one keep it. A step that fans out, like [`generate_ngrams`](../../functions/search/tokenizers/generate-ngrams.md) or a synonym step, has its own positions rebased onto the parent stream. Only steps that assign positions themselves — [`classify_text`](../../functions/search/tokenizers/classify-text.md), [`find_nearest_words`](../../functions/search/tokenizers/find-nearest-words.md), [`expand_solr_synonyms`](../../functions/search/tokenizers/expand-solr-synonyms.md) and [`union`](./union.md) — keep their stacked numbering. If the first step rejects a value outright, that value yields no tokens at all and the following values are unaffected.

When offsets are available they always index the original input: each step's offsets are rebased into the span of the parent token they came from, and a token that reaches the end of its parent's text inherits the parent's end offset. The pipeline itself never transforms bytes: case folding, accent handling and Unicode normalization are each step's own business.

## Examples

### Delimiter then text analysis

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_001" />

### Three-step pipeline with stopwords

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_002" />

### N-grams then normalization

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_003" />

### Longer chain

Grouping with parentheses changes nothing: `(a | b) | c` is the flat chain `a | b | c`:

<SqlLogicTest id="reference/sql/statements/create-text-search-dictionary/pipeline/example_004" />

## See also

- [`union`](./union.md) — run analyzers in parallel and merge their tokens
- [CREATE TEXT SEARCH DICTIONARY](./index.md)

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
