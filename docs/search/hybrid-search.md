---
redirect_from:
    - /docs/sql/indexes/inverted/hybrid-search
    - /docs/cookbook/search/hybrid-search
title: Hybrid Search
description: "Combine BM25 full-text ranking with vector similarity in one query: filter with @@ and order by distance, or merge rankings with Reciprocal Rank Fusion."
sidebar_position: 9
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Hybrid Search

Keyword search matches the words a shopper typed. Vector search matches what they meant. **Hybrid search** combines a lexical signal (full-text [`@@`](./full-text-search.md) matching, ranked by [BM25](./relevance.md)) with a [vector](./vector-search.md) signal (ANN distance). A single [inverted index](./index.md) can cover both a text column and a vector column, so you can rank by meaning, filter by keyword and fuse the two without leaving the query. There are two common strategies.

If you are evaluating SereneDB as a [hybrid search database](https://serenedb.com/use-cases/hybrid-search-database), start there; this page is the reference for writing the queries.

```mermaid
flowchart LR
    q["query"] --> lex["lexical branch<br/>@@ + BM25"]
    q --> vec["vector branch<br/>ANN distance"]
    lex --> fuse{"combine"}
    vec --> fuse
    fuse -->|"filter + rank"| fa["Filtered ANN"]
    fuse -->|"rank both, fuse ranks"| rrf["RRF"]
```

The first sections walk from a plain nearest-neighbor search up to a hybrid that catches results keyword search alone would miss. Five products sit in an `items` table, each with a `name` and a three-dimensional `emb` vector. In production you fill `emb` by running the text through an embedding model and storing the vector it returns, usually hundreds of dimensions wide. The three numbers here are written by hand so the distances stay easy to read: the first axis is roughly "made for running". `emb` is indexed with `ivf` on the `l2` metric, so `<->` gives Euclidean distance and smaller means closer.

The [Filtered ANN](#filtered-ann) and [Score fusion](#score-fusion) sections also query a `catalog` table with a text, a verbatim and a vector column in one index. Run both setups in an empty database, and every example on the page runs in order:

<details>
<summary>Setup: schema and sample data</summary>

<SqlLogicTest id="search/hybrid-search-examples/setup" />

<SqlLogicTest id="search/hybrid-search/setup" />

</details>

## Rank by meaning

`emb <-> query` is the distance from each row to your query vector. Order by it, take the top k and you have semantic search. Notice "marathon racer" ranks second even though it shares no words with a running query, because its embedding sits right next to the running shoes.

<SqlLogicTest id="search/hybrid-search-examples/example_001" />

## Where keyword search falls short

Search the word "running" and you only get the rows that literally contain it. "Marathon racer" is exactly what the shopper wants and it is nowhere to be found.

<SqlLogicTest id="search/hybrid-search-examples/example_002" />

## Filtered ANN

When one signal is a hard filter and the other ranks, put the filter in `WHERE` and the vector distance in `ORDER BY`. This restricts the candidate set, then ranks the survivors by similarity. Filtered ANN is the right choice when the filter is meaningful (a category, a permission, a required keyword) and you only want similarity to order the matches.

The examples in this section and the next use a `catalog` table indexed on a text column (`name`), a verbatim column (`category`) and a vector column (`emb`) in one inverted index. The filter can be a full-text predicate:

<SqlLogicTest id="search/hybrid-search/example_001" />

…or a structured / verbatim predicate:

<SqlLogicTest id="search/hybrid-search/example_002" />

### Filter by keyword, rank by vector

On the `items` table, the keyword match is the hard filter and the vector is the sort. Great when the keyword is a firm requirement and you just want the closest matches ordered by meaning.

<SqlLogicTest id="search/hybrid-search-examples/example_003" />

## Score fusion

When both signals should *rank* results — neither is a strict filter — fuse two independently-ranked result lists. How you fuse depends on whether the scores are comparable:

- **Weighted sum** (`α·s₁ + β·s₂`) works when the scores share a scale. Lexical and vector scores usually do **not**: a BM25 magnitude and a cosine/L2 distance live on different scales, so a raw weighted sum is dominated by whichever scale is larger.
- **Reciprocal Rank Fusion (RRF)** sidesteps the scale problem by combining *ranks* instead of scores: each document's contribution is `1 / (k + rank)` summed across branches. This is the standard choice for lexical + vector fusion.

The query below runs a BM25 branch and a vector branch, ranks each independently and fuses them with RRF. The vector distance is ascending (nearer is better), so its branch orders by `dist`; the BM25 branch orders by score descending:

<SqlLogicTest id="search/hybrid-search/example_003" />

Each branch caps its contribution with a per-branch `LIMIT` (the window size), assigns ranks with `RANK()`, so rows that tie on score share a rank, and the outer query sums `1 / (k + rank)` per id. See [Reciprocal Rank Fusion](./recipes/ranking/reciprocal-rank-fusion.md) for the full treatment of `k`, window size and tuning, and for blending any two ranked queries.

### Fuse both with reciprocal rank fusion

On the `items` table, neither signal is a gate, so both run and the rankings blend. The one thing that changes when a branch ranks by vector distance is the sort direction: BM25 scores are better when *higher* (`ORDER BY s DESC`), but distance is better when *smaller*, so the vector branch ranks ascending (`ORDER BY dist`). Flip either one and the fusion rewards the worst matches of that branch.

Fused, "marathon racer" finally surfaces: the keyword branch never sees it, but the vector branch ranks it high enough to make the cut.

<SqlLogicTest id="search/hybrid-search-examples/example_004" />

## See also

- [Vector Search](./vector-search.md): building `ivf` indexes, choosing a metric and tuning recall
- [Full-Text Search](./full-text-search.md)
- [Reciprocal Rank Fusion](./recipes/ranking/reciprocal-rank-fusion.md): RRF theory and tuning, and the fusion pattern on its own
- [Reranking](./recipes/ranking/reranking.md): sort the fused results again with an LLM or a cross-encoder
- [BM25 vs TF-IDF](./bm25-vs-tf-idf.md)
- [Vector functions reference](../reference/sql/functions/vector.md): `l2_distance`, `cosine_distance` and the distance operators
