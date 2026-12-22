# analysis

Tokenizers turn a value into the terms the index stores and a query looks up. Indexing and searching use the same tokenizer: that is why a query finds what was indexed.

There is one file per tokenizer: `ngram_tokenizer`, `stemming_tokenizer`. `tokenizer`, `token_batch` and `token_sink` are what a tokenizer and the reader of its terms agree on. `pipeline_tokenizer` and `union_tokenizer` combine others, and `tokenizer_config` creates a tokenizer from its options; `server/catalog/tokenizer` keeps the created ones. `sql_tokenizer` runs an SQL expression, which only the database can evaluate: it hands the library what evaluates it.

| Directory | What is in it |
|---|---|
| `delim` | splitting a text at delimiters |
| `dict` | tables of words: stop words, stems |
| `fast_text` | fastText models, for the tokenizers that classify a text or look for its nearest neighbors |
| `segment` | which parts of a text between two word boundaries become terms |

Where words and sentences end, upper and lower case, and normalization are Unicode's: `utils/icu`.
