---
redirect_from:
    - /docs/cookbook/search
title: Search
description: "SQL recipes for full-text, vector and hybrid search with SereneDB inverted indexes. Each recipe solves one task, such as autocomplete or faceted search."
sidebar_position: 20
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Search

Examples demonstrating SereneDB's full-text search capabilities using inverted indexes.

| Example | Description |
|---|---|
| [Exact Value Matching](./matching/exact-values.md) | Match precise values, multiple alternatives and negation |
| [Range Queries](./matching/ranges.md) | Compare and filter indexed terms by lexicographic order |
| [Case-Sensitivity and Diacritics](./matching/case-and-diacritics.md) | Normalize case and accents for flexible or strict matching |
| [Wildcard Search](./matching/wildcards.md) | Pattern matching with `_` and `%` wildcards |
| [Phrase and Proximity Search](./matching/phrases-and-proximity.md) | Match tokens in sequence, combine with analytics |
| [Stemming and Stopwords](./matching/stemming-and-stopwords.md) | Fold word forms together and drop noise words |
| [Synonyms](./matching/synonyms.md) | Match the words a shopper types to the words your catalog uses |
| [Fuzzy Search](./matching/fuzzy-search.md) | Typo-tolerant matching with Levenshtein distance and n-gram similarity |
| [Spell Correction](./matching/spell-correction.md) | "Did you mean" corrections from the indexed vocabulary via fuzzy matching |
| [Autocomplete](./results/autocomplete.md) | Prefix type-ahead suggestions ranked by popularity |
| [One Search Box](./matching/one-search-box.md) | Search every column of a table through one indexed field |
| [BM25 vs TF-IDF](../bm25-vs-tf-idf.md) | How the two scorers rank results, and which one to use |
| [Relevance Tuning](./ranking/relevance-tuning.md) | Boost fields and blend business signals into the score |
| [Recency and Decay](./ranking/recency-and-decay.md) | Blend relevance with freshness decay and popularity saturation |
| [Pinned Results](./ranking/pinned-results.md) | Promote chosen results to the top of an organic ranking |
| [Reciprocal Rank Fusion](./ranking/reciprocal-rank-fusion.md) | Combine results from multiple ranked queries into one |
| [Semantic and Hybrid Search](../../cookbook/search/hybrid-search.md) | Rank by vector meaning and fuse it with keyword search |
| [Chunks and Embeddings](./indexing/chunks-and-embeddings.md) | Split long documents into passages and embed each one |
| [Reranking](./ranking/reranking.md) | Sort the top results again with an LLM or a cross-encoder |
| [Vector Search over Parquet](./indexing/vectors-in-parquet.md) | Nearest-neighbor and hybrid search over embeddings in Parquet files |
| [RAG Evaluation](./ranking/rag-evaluation.md) | Score retrieval against labelled queries with recall@k, MRR and nDCG |
| [Finding Similar Documents](./results/similar-documents.md) | Find near matches by vector distance or MinHash signatures |
| [Faceted Search](../facets.md) | Count how many results sit behind each category or brand from the index |
| [Tag Cloud](./analytics/tag-cloud.md) | Rank a text column's vocabulary by how often each term is written |
| [Significant Terms](./analytics/significant-terms.md) | Find terms over-represented in a subset versus the whole corpus |
| [Counting Unique Results](./results/counting.md) | Count hits and unique values over a search, exact or approximate |
| [Collapsing and Grouping Results](./results/grouping.md) | Collapse to one result per group or return the top N per group |
| [Search with Joins and Analytics](./analytics/joins-and-aggregates.md) | Join matched rows to other tables and roll them up |
| [Highlighting](../highlighting.md) | Wrap matched terms in snippets and pull raw offsets |
| [Pagination](./results/pagination.md) | Page through ranked results with LIMIT/OFFSET or keyset |
| [Match Several Terms](./matching/several-terms.md) | Match rows that contain at least N of several terms |
| [Saved Searches](./results/saved-searches.md) | Match a document against stored queries for reverse search and alerting |
| [Geospatial Search](../../cookbook/search/geospatial-search.md) | Filter by distance, mix location with keyword search and roll points into a heatmap grid |
| [Searching JSON](../../cookbook/search/json-search.md) | Full-text and range queries over nested JSON fields |
| [Computed Values](./indexing/computed-values.md) | Index expressions and generated columns, then query them |
| [Indexing Views](../../cookbook/search/indexing-views.md) | Build the index on a view to search projections, joins and files |
| [Indexing External Data](../../cookbook/search/indexing-external-data.md) | Full-text search over Parquet/CSV files on S3 or local disk |
| [Search over Iceberg](./indexing/iceberg.md) | Keep a search index over an Iceberg table that any engine writes to |

These are task-oriented recipes. For the authoritative reference see [Inverted Index](../index.md), [Full-Text Search](../full-text-search.md) and [Full-Text Search Functions](../../reference/sql/functions/search/full-text.md).

Each recipe sets up its own small dataset. The shared [setup](#setup) below backs the earlier matching and ranking examples.

## Setup {#setup}

<SqlLogicTest id="search/recipes/index/example_001" />
