---
redirect_from:
    - /docs/sql/functions/search/tokenizers/remove_stopwords
    - /docs/sql/statements/create_text_search_dictionary/stopwords
title: "remove_stopwords: drop stop words"
sidebar_label: remove_stopwords
description: "Remove stop words such as `the` and `a` from full-text search tokens, using an inline list or a stop-word file, after a tokenizer in a pipeline."
split: headings
sidebar_position: 16
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# remove_stopwords: drop stop words

The `remove_stopwords` template removes the words listed in `STOPWORDS`, or loaded from `STOPWORDS_PATH`, from the token stream rather than producing tokens of its own. Dropping very common words (`the`, `a`, `is`) shrinks the index and keeps high-frequency terms from dominating relevance scores.

Because it is a filter, it is normally used on the output of an earlier tokenizer, as a stage inside a [`pipeline`](../../../statements/create-text-search-dictionary/pipeline.md) after a template such as [`split_text`](./split-text.md), and after the [`normalize_tokens`](./normalize-tokens.md) stage that folds the case the list is spelled in. Set `HEX = true` when the stop words are supplied as hex-encoded byte strings.

**As a function:** `remove_stopwords(value, stopwords := [], stopwords_path := '', hex := false)` — the value first, then the options in the order below. See [tokenizer functions](./index.md) for how a value, a list and a chain of calls behave.

<SqlLogicTest id="reference/sql/functions/search/tokenizers/remove-stopwords/function_form" />

## Options

| Option | Type | Default | Description |
|---|---|---|---|
| `STOPWORDS` | string | `''` | Words to drop: a list of strings, `['the', 'a', 'an']`, or one string of comma-separated double-quoted words, `'"the","a","an"'`. In the string form each element is whitespace-stripped and must be wrapped in double quotes, otherwise `Invalid format of list of words(should be comma-separated and quoted)` is raised; empty entries — `""`, or nothing at all between two commas — are skipped, and because the value is split on commas before the quotes are removed a stop word cannot itself contain a comma there — use the list form or `HEX` for that. An empty list filters nothing |
| `STOPWORDS_PATH` | string | `''` | Path to a stop-word file, or to a directory whose files are all loaded. Each line contributes the text up to its first whitespace; the words add to `STOPWORDS`. A path that does not exist fails at `CREATE` with `File "<path>" referenced by option "stopwords_path" does not exist`, and one whose files cannot be read fails with `Cannot open file "<file>": <reason>` |
| `HEX` | boolean | `false` | Hex-decode every entry of `STOPWORDS` before it goes into the set, which lets a stop word hold arbitrary bytes. Hex digits of either case, an even number of them; an entry that is not valid hex fails with `invalid hex stopword` |

`CREATE TEXT SEARCH DICTIONARY` reads the files in `STOPWORDS_PATH` when you create the dictionary. Changing or deleting those files leaves the dictionary's stop words unchanged.

## Tokenization

`remove_stopwords` compares each token it receives against the list and drops the ones that match, passing everything else through unchanged. Matching is byte-exact: the incoming token is compared as it arrives, with no case folding, normalization, accent folding or whitespace trimming, so a list containing `the` does not remove `The`. Put a case-folding stage before it — [`split_text`](./split-text.md) or [`normalize_tokens`](./normalize-tokens.md) with `case := 'lower'` — when you want case-insensitive filtering. A surviving token keeps both its value and its offsets.

On its own the template treats the whole input value as a single token, so the result is either that one token or no tokens at all.

| Input | STOPWORDS | Output tokens |
|---|---|---|
| `the` | `"the","a","an","is"` | _(empty — removed)_ |
| `cat` | `"the","a","an","is"` | `cat` |

<SqlLogicTest id="reference/sql/functions/search/tokenizers/remove-stopwords/example_001" />

`STOPWORDS` and `STOPWORDS_PATH` are both optional. With neither, or with a list that has no entries, the set is empty and every token passes through, so the dictionary filters nothing.

### Filtering inside a pipeline

In practice `remove_stopwords` follows a tokenizer. A [`pipeline`](../../../statements/create-text-search-dictionary/pipeline.md) that splits on spaces and then filters drops the common words from a phrase while keeping the rest. A dropped token leaves no position gap: a position whose tokens are all dropped disappears and the later positions close up, while tokens that shared a position with a dropped one, such as its synonyms, keep it.

| Input | Pipeline | Output tokens |
|---|---|---|
| `the cat is a animal` | `split_text_csv` (space) → `remove_stopwords` | `cat`, `animal` |

<SqlLogicTest id="reference/sql/functions/search/tokenizers/remove-stopwords/example_002" />

### Hex-encoded stopwords

With `HEX = true` the stop words are decoded from hex before matching, so `616263` filters the token `abc`:

<SqlLogicTest id="reference/sql/functions/search/tokenizers/remove-stopwords/example_003" />

`HEX` changes only how the list is read, never how a token is read: the decoded bytes are compared against the incoming token as-is. Duplicate entries are harmless, since the list becomes a set, and a token that is not valid UTF-8 is matched like any other byte string.

## See also

- [`split_text`](./split-text.md) — the word splitter that usually precedes `remove_stopwords`
- [pipeline](../../../statements/create-text-search-dictionary/pipeline.md) — chain a tokenizer before `remove_stopwords`
- [CREATE TEXT SEARCH DICTIONARY](../../../statements/create-text-search-dictionary/index.md)
