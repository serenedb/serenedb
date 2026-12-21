---
redirect_from:
    - /docs/cookbook/search/reranking
title: Reranking Search Results with an LLM or a Cross-Encoder
sidebar_label: Reranking
sidebar_position: 6
description: "Rerank keyword, vector or hybrid search results in SQL. Take the top candidates, rate each one with ai_rerank or a cross-encoder reranker, and sort them again."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Reranking Search Results with an LLM or a Cross-Encoder

Reranking sorts the first results of a search again with a slower and more accurate model. The search finds candidates in the whole table. The reranker then reads each candidate together with the query and rates how well it answers.

This recipe reranks a keyword search and a hybrid search in SQL with [`ai_rerank`](../../../reference/sql/functions/ai.md#ai_rerank), which asks a chat model. It then does the same with a cross-encoder model in Python.

Reranking is often the last retrieval step of a [vector database for RAG](https://serenedb.com/use-cases/rag-database), before the passages reach the chat model.

The examples use a local [Ollama](https://ollama.com/) server with the `all-minilm` embedding model and the `qwen2.5:7b` chat model. Any provider with an OpenAI-compatible API works too, see [Providers](../../../reference/sql/functions/ai.md#providers):

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/secrets" />

<details>
<summary>Schema and sample data</summary>

`articles` holds eight help articles. One [inverted index](../../index.md) covers their text and their embeddings.

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/setup" />

</details>

## Rerank a keyword search

A user asks `how do I restore a backup`. [BM25](../../bm25-vs-tf-idf.md) ranks the articles that contain any of these words. The article about recovering the data comes last, because *backup* is the only word it shares with the question:

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/keyword" />

Put that search in a subquery and sort its rows by `ai_rerank`:

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/rerank" />

The two articles about restoring a backup come first. "Restore a deleted account" was second and left the top 3.

The `LIMIT` of the subquery sets how many rows the model rates. Without the subquery, `ai_rerank` runs for every row that matches.

## Rerank a hybrid search

A [hybrid search](../../hybrid-search.md) also finds articles that use other words than the question. Here [Reciprocal Rank Fusion](./reciprocal-rank-fusion.md) puts "Restore a deleted account" first, because it's second in both the keyword and the vector ranking:

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/hybrid" />

The fused rows become the candidates for the reranker:

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/rerank_hybrid" />

`rrf` is the second sort key, so rows with the same score keep the order of the hybrid search.

## Pass the search text from an application

`ai_rerank` takes the query as a constant, and a bound parameter raises an error. Store the text in a session setting and read it with `current_setting`. With `true` as its last argument, `set_config` keeps the value until the transaction ends:

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/setting" />

The same search from Python with [psycopg](../../../integrations/drivers/python.md):

```python
import psycopg

SEARCH = """
SELECT id, title
FROM (
    SELECT id, title, body
    FROM articles
    WHERE body @@ %s
    ORDER BY BM25(articles.tableoid) DESC
    LIMIT 20
) AS candidates
ORDER BY ai_rerank(current_setting('app.search'), body, secret_name := 'local_chat') DESC
LIMIT 3
"""


def search(conn, text):
    with conn.transaction():
        conn.execute("SELECT set_config('app.search', %s, true)", (text,))
        return conn.execute(SEARCH, (text,)).fetchall()


with psycopg.connect("host=localhost port=7890 dbname=postgres user=postgres") as conn:
    print(search(conn, "how do I restore a backup"))
```

## Choose a reranker model

Test the model on questions whose best answer you know. In this example `qwen2.5:7b` rates the two right articles at 0.7 and 0.6. The smaller `qwen2.5:0.5b` gives all eight articles the same score, so it can't sort them.

A cross-encoder is a small model that is trained for this one task. It reads the query and a document together and returns a score. An embedding model such as `all-minilm` reads each text on its own, which is why its vectors can be stored and indexed before the search.

## Rerank with a cross-encoder in Python

`ai_rerank` calls chat models only, so run a cross-encoder in the application. Fetch the candidates from SereneDB and rate them with the [Sentence Transformers](https://www.sbert.net/docs/cross_encoder/usage/usage.html) library:

```bash
pip install sentence-transformers "psycopg[binary]"
```

```python
import psycopg
from sentence_transformers import CrossEncoder

model = CrossEncoder("cross-encoder/ms-marco-MiniLM-L6-v2")

CANDIDATES = """
SELECT id, title, body
FROM articles
WHERE body @@ %s
ORDER BY BM25(articles.tableoid) DESC
LIMIT 20
"""


def search(conn, text, limit=3):
    candidates = conn.execute(CANDIDATES, (text,)).fetchall()
    if not candidates:
        return []
    ranked = model.rank(text, [body for _, _, body in candidates], top_k=limit)
    return [(*candidates[hit["corpus_id"]][:2], round(float(hit["score"]), 2)) for hit in ranked]


with psycopg.connect("host=localhost port=7890 dbname=postgres user=postgres") as conn:
    for row in search(conn, "how do I restore a backup"):
        print(row)
```

It puts the same two articles first:

```text
(5, 'Test your backups', 4.16)
(2, 'Recover after a disk failure', 0.91)
(4, 'Restore a deleted account', -2.92)
```

The scores of this model can be below 0 or above 1. Use them to sort the results of one query.

## Choose how many candidates to rerank

A reranker only sorts what the first search found. If the best article isn't among the candidates, it stays out of the results.

Every candidate costs time. `ai_rerank` sends one request for each candidate, up to 16 of them at the same time, so 50 candidates take about as long as four requests. The setting `sdb_ai_max_concurrent_requests` changes the 16.

To find a good number, record the results for 20, 50 and 100 candidates as separate runs in [RAG Evaluation](./rag-evaluation.md) and compare their nDCG. A model reads a limited number of tokens, so rerank [passages](../indexing/chunks-and-embeddings.md) of long documents.

## Keep the search working when the provider fails

By default one failed request fails the query. With `sdb_ai_throw_on_error` off, a row that the model couldn't rate gets a `NULL` score. Sort these rows last and by their BM25 score. While the provider is down, the search then returns the BM25 order:

<SqlLogicTest id="search/recipes/ranking/reranking_ollama/fallback" />

A failed request is retried three times by default, which takes about 3.5 seconds. With `sdb_ai_max_retries = 0` it isn't retried. HTTP 401, 403, 404 and 422 fail the query even with these settings, because they mean a wrong key, endpoint or model. See [Errors, retries and quotas](../../../reference/sql/functions/ai.md#errors).

## See also

- [AI Functions](../../../reference/sql/functions/ai.md): providers, parameters and quotas for `ai_rerank`
- [RAG Evaluation](./rag-evaluation.md): measure whether a reranker improves your results
- [Semantic and Hybrid Search](../../hybrid-search.md): ways to find the candidates
- [Reciprocal Rank Fusion](./reciprocal-rank-fusion.md): merge rankings without a model
