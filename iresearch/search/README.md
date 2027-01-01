# search

From a filter to its answer. A filter (`filters`) says what to look for and is the same for the whole index. For one segment it becomes a query (`queries`), which knows its terms and their postings there. `plan` makes a root of the query, and running the root gives the answer.

There is a kind of root for every kind of answer:

| Directory | The answer |
|---|---|
| `ann` | the nearest vectors |
| `count` | how many documents match |
| `docs` | the documents that match |
| `hits` | the documents that match, with their scores |
| `offsets` | where in a document the match is, for highlighting |
| `top` | the best documents by score, passing over those that can't be among them |

Inside a root, a part of the query plays one of three roles:

| Directory | The role |
|---|---|
| `fill` | marks all its matches in a window of documents |
| `lead` | goes from match to match and so decides which documents are looked at |
| `probe` | says whether a given document matches |

Roots and roles are built from:

| Directory | What is in it |
|---|---|
| `bitset` | sets of documents as bits, for a window or a whole segment |
| `boolean` | AND, OR and NOT: which clause leads, which ones probe or fill |
| `leaf` | reading the postings of one term |
| `match` | checking a document whose terms match: phrases, n-grams, nested documents, shapes, vectors |
| `plan` | the way from a query to a root, and what its run did (`profile`) |
| `scorers` | BM25 and the other scores, and the statistics they need |
| `terms` | the terms a prefix, a pattern, a range or a fuzzy word stands for |

And what is before and beside them:

| Directory | What is in it |
|---|---|
| `explain` | why a document has its score: its terms, weights and sums as a tree |
| `filters` | the filters, one file per kind |
| `filters/rules` | rules that make a tree of filters simpler before it runs |
| `parser` | Lucene's query syntax |
| `queries` | a filter prepared for one segment |
