---
redirect_from:
    - /docs/sql/functions/search
title: Search Functions
sidebar_label: Overview
description: "SQL functions for full-text, vector and geospatial search on an inverted index. Find the reference for matching, BM25 scoring and highlighting."
split: headings
sidebar_position: 23
---

These functions operate on an [inverted index](../../../../search/index.md) — SereneDB's index for full-text, vector and geospatial search. You build a query (most often with the [`@@`](./full-text.md#match-operator) operator and a [`TSQUERY`](../../types/tsquery.md)), optionally rank matches with a relevance scorer and highlight them. The reference is grouped by purpose:

| Page | Functions |
| :--- | :--- |
| [Full-Text](./full-text.md) | The `@@` match operator, `TSQUERY` constructors and operators, PostgreSQL-compatible parsers, convenience predicates and `ts_lexize` |
| [Tokenizers](./tokenizers/index.md) | Every dictionary template as a scalar function — `split_text`, `stem_words`, `generate_ngrams`, `split_text_csv` and the others — one reference page each, for ad hoc analysis without a dictionary |
| [Term Dictionary](./term-dictionary.md) | Facet counts, distinct values, autocomplete and min/max via the `ts_dict_*` aggregates read from the index dictionary |
| [Vector](../vector.md) | `l2_distance`, `cosine_distance`, `l1_distance` and the `<->` operator |
| [Geo](./geo.md) | `ST_Intersects`, `ST_Contains`, `ST_Distance_Between`, `ST_Distance_Centroid` |
| [Scoring](./scoring.md) | `BM25`, `TFIDF` and the other relevance scorers |
| [Highlighting](./highlighting.md) | `ts_highlight`, `ts_offsets` |

For task-oriented guides see [Full-Text Search](../../../../search/full-text-search.md), [Vector Search](../../../../search/vector-search.md) and [Geospatial Search](../../../../sql/indexes/inverted/geospatial-search.md).
