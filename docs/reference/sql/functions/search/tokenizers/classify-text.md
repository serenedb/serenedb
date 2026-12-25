---
redirect_from:
    - /docs/sql/functions/search/tokenizers/classify_text
    - /docs/sql/statements/create_text_search_dictionary/classification
title: "classify_text: label text with fastText"
sidebar_label: classify_text
description: "Classify text with a fastText model and index each document under the predicted labels, such as topic or language. Set top_k and a probability threshold."
split: headings
sidebar_position: 1
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# classify_text: label text with fastText

The `classify_text` template runs a pre-trained text-classification model over the input and emits its predicted category labels as tokens. This lets you index documents by an inferred property — topic, language, sentiment — and then query them by label like any other term, without storing the label yourself.

At index and query time the analyzer hands the value to a [fastText](https://fasttext.cc/) supervised model loaded from `MODEL_LOCATION` and turns the model's predictions into terms. `TOP_K` caps how many of the highest-scoring labels are emitted and `THRESHOLD` drops any whose probability falls below the given score.

The model file is **required** and must exist on the server host when the dictionary is created; a file the loader rejects fails with `failed to load fasttext model from: <path>, error: <...>` and no dictionary is created. The model may be a full `.bin` or a quantized `.ftz` file, and it has to be a supervised model: one trained with `skipgram` or `cbow` fails with `classify_text: <path> is not a supervised model`, and no dictionary is created. Dictionaries that name the same `MODEL_LOCATION` share one in-memory copy of the model.

Classification and [`find_nearest_words`](./find-nearest-words.md) are the two model-backed templates — use `classify_text` to tag a document with predicted categories, and `find_nearest_words` to expand it with semantically related terms.

**As a function:** `classify_text(value, model_location := '', top_k := 1, threshold := 0)` — the value first, then the options in the order below. See [tokenizer functions](./index.md) for how a value, a list and a chain of calls behave.

<SqlLogicTest id="reference/sql/functions/search/tokenizers/classify-text/function_form" />

## Options

| Option | Type | Default | Description |
|---|---|---|---|
| `MODEL_LOCATION` | string — a path on the server host | **required** | Path to the fastText model file. Its existence is checked when the dictionary is created, so a path that is not there fails with `File "<path>" referenced by option "model_location" does not exist`; omitting the option altogether fails with `classify_text: empty model location` |
| `TOP_K` | integer | `1` | Maximum number of highest-scoring labels emitted per value. Must be greater than zero, otherwise `classify_text: top_k must be positive` |
| `THRESHOLD` | double | `0.0` | Minimum probability a label must reach to be emitted. Must lie in `[0.0, 1.0]`, otherwise `invalid value in "threshold" parameter. Should be in [0, 1]`. The default keeps every label the model returns |

## Tokenization

The value goes to the model as one line. The model's own reader splits it on ASCII whitespace only — space, tab, carriage return, vertical tab, form feed and NUL — and looks each word up in the model's dictionary. A word the model does not know contributes its character n-grams when the model was trained with them (`minn` and `maxn` above `0`) and nothing otherwise; a model trained with `wordNgrams` above `1` also reads each run of up to that many consecutive words. A newline is where that line ends: the reader stops at the first `\n` in the value and reads it as fastText's end-of-sentence marker `</s>`, so anything after it is never classified. Nothing is folded on the way in: no case conversion, no accent folding, no Unicode normalization, so the input bytes reach the model unchanged.

The emitted tokens are the model's label strings, copied verbatim from the model file, which means the label prefix (`__label__`, unless the model was trained with another one) is part of the term. Labels arrive ordered by descending probability, capped at `TOP_K`, and a label is kept only when its probability is at least `THRESHOLD`, so one value yields between zero and `TOP_K` tokens. The input text itself is never emitted.

All labels of one value share a single position: they form one stacked set rather than a sequence, so a phrase or proximity query cannot order them. Each label also carries the offsets of the whole value — start `0`, end the length of the value in bytes — because a predicted label has no span of its own in the text.

An empty value produces no tokens at all, and so does a value with no word the model knows when the model has no character n-grams. All four [feature flags](../../../statements/create-text-search-dictionary/index.md#feature-flags) — `FREQUENCY`, `POSITION`, `NORM` and `OFFSET` — are accepted with this template, as long as their dependencies hold: `OFFSET` requires `POSITION`, and `POSITION` and `NORM` require `FREQUENCY`.

## Examples

Point `MODEL_LOCATION` at a trained fastText classifier and choose how many labels to keep. This dictionary emits at most three labels per value and drops any whose probability is below `0.5`:

<SqlLogicTest id="reference/sql/functions/search/tokenizers/classify-text/example_001" />

With the dictionary attached to a text column in a `USING inverted` index, each document is indexed under its predicted labels, so a query for a label matches every document the model assigned it. Which labels those are is the model's business alone: the model file fixes both the label set and the prefix carried by every term.

## See also

- [`find_nearest_words`](./find-nearest-words.md) — expand text with semantically related terms
- [Full-Text Search](../../../../../search/full-text-search.md)
- [CREATE TEXT SEARCH DICTIONARY](../../../statements/create-text-search-dictionary/index.md)
