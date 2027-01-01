# analysis

Tokenizers turn a value into the terms the index stores and a query looks up. Indexing and searching use the same tokenizer: that is why a query finds what was indexed.

`tokenizers` has one file per tokenizer; `pipeline`, `union`, `shingle` and `wildcard` there work on the terms of others. The files outside the directories are what a tokenizer and the reader of its terms agree on: `tokenizer`, `token_batch`, `token_sink`. How the database stores the options of a tokenizer and combines them by name is in `server/catalog/tokenizer`, and so are the tokenizers that evaluate SQL.

| Directory | What is in it |
|---|---|
| `delim` | splitting a text at delimiters |
| `dict` | words and their stems: stop words, the Snowball stemmer, tables of strings |
| `fast_text` | fastText models, for the tokenizers that classify a text or look for its nearest neighbors |
| `segment` | which parts of a text between two word boundaries become terms |
| `tokenizers` | the tokenizers, one file each |

Where words and sentences end, upper and lower case, and normalization are Unicode's: `utils/icu`.
