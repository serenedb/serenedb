---
title: Graph Similarity Functions
sidebar_label: Similarity
description: "Find similar vertices, predict missing edges and calculate node embeddings over a property graph in SQL: Jaccard, Adamic-Adar, nearest neighbors, FastRP."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Similarity functions compare the vertices of a graph by their neighbors:

| Question | Functions |
| :--- | :--- |
| Who has the same neighbors? | [`node_similarity`](#node_similarity) |
| Which edges are missing, or will come next? | [`adamic_adar`](#adamic_adar), [`resource_allocation`](#resource_allocation), [`preferential_attachment`](#preferential_attachment) |
| Who has similar surroundings? | [`fast_random_projection`](#fast_random_projection), [`k_nearest_neighbors`](#k_nearest_neighbors) |

All but [`fast_random_projection`](#fast_random_projection) return pairs of vertices and are called in `FROM`. Every function also takes the arguments `vertex_labels` and `edge_labels`, described in [Arguments](./index.md#arguments).

The examples on this page use a graph of people, the people they know and the films they like:

<SqlLogicTest id="reference/sql/functions/graph/similarity/social" />

## Common neighbors {#common-neighbors}

### `node_similarity` {#node_similarity}

How much the neighbors of two vertices overlap, for every vertex the `top_k` that are most similar to it. The neighbors of a vertex are those to which its edges lead. With `C` common neighbors, and `A` and `B` neighbors of the two vertices, the metrics are:

| Metric | Similarity |
| :--- | :--- |
| `jaccard` | `C / (A + B - C)` |
| `overlap` | `C / least(A, B)` |
| `cosine` | `C / sqrt(A * B)` |
| `common_neighbors` | `C` |

Vertices without a common neighbor don't form a pair. Every pair appears in both directions, unless `top_k` leaves out one of them.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `metric` | `TEXT` | `'jaccard'` | How to compare: `jaccard`, `overlap`, `cosine` or `common_neighbors` |
| `top_k` | `BIGINT` | `10` | The most pairs for each source |
| `min_similarity` | `DOUBLE` | `0.0` | Leave out pairs that are less similar |
| `directed` | `BOOLEAN` | `true` | Whether only the vertices to which the edges lead are neighbors; with `false` those from which they come are too |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `JSON` | A vertex |
| `target` | `JSON` | A vertex similar to it |
| `similarity` | `DOUBLE` | The similarity |

People with a similar taste in films:

<SqlLogicTest id="reference/sql/functions/graph/similarity/node_similarity" />

## Missing edges {#missing-edges}

These functions score pairs of vertices without an edge between them: the higher the score, the more likely an edge is missing or will be added. They return the `top_k` best pairs for every vertex. The direction of the edges doesn't matter.

### `adamic_adar` {#adamic_adar}

Adds up `1 / ln(n)` over the common neighbors of two vertices, where `n` is the number of neighbors of the common one: a neighbor with few connections says more about the two than one that everybody knows. A pair without a common neighbor isn't returned.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `top_k` | `BIGINT` | `10` | The most pairs for each source |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `JSON` | A vertex |
| `target` | `JSON` | A vertex without an edge to it |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/similarity/adamic_adar" />

### `resource_allocation` {#resource_allocation}

Adds up `1 / n` over the common neighbors of two vertices, where `n` is the number of neighbors of the common one. Neighbors with many connections count even less than in [`adamic_adar`](#adamic_adar). A pair without a common neighbor isn't returned.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `top_k` | `BIGINT` | `10` | The most pairs for each source |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `JSON` | A vertex |
| `target` | `JSON` | A vertex without an edge to it |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/similarity/resource_allocation" />

### `preferential_attachment` {#preferential_attachment}

Multiplies the numbers of neighbors of two vertices, for graphs in which those with many edges attract more of them. The vertices need no common neighbor. One without edges isn't returned.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `top_k` | `BIGINT` | `10` | The most pairs for each source |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `JSON` | A vertex |
| `target` | `JSON` | A vertex without an edge to it |
| `score` | `BIGINT` | The score |

<SqlLogicTest id="reference/sql/functions/graph/similarity/preferential_attachment" />

## Embeddings {#embeddings}

### `fast_random_projection` {#fast_random_projection}

Gives every vertex a vector, so that vertices with similar surroundings get vectors that point in similar directions. The method is known as FastRP. Every vertex starts with a random vector. In every round it takes the average of the vectors of the vertices to which its edges lead, and the embedding is the sum of these averages. So it takes in vertices as many edges away as there are rounds. A vertex without outgoing edges gets a vector of zeros, unless `self_influence` is given.

Two calls with different seeds give vectors that can't be compared with each other.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `dimensions` | `BIGINT` | `128` | The length of the vectors |
| `iteration_weights` | `DOUBLE[]` | `[0.0, 1.0, 1.0]` | How much each round counts in the sum; the length of the list is the number of rounds |
| `self_influence` | `DOUBLE` | `0.0` | How much the random vector of the vertex itself counts in the sum |
| `normalization_strength` | `DOUBLE` | `0.0` | Above 0, vertices with many edges influence others more, below 0 less |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `embedding` | `FLOAT[]` | The vector |

[`k_nearest_neighbors`](#k_nearest_neighbors) finds the people whose vectors are the nearest. The films have a property `embedding` of their own, so the result gets another name:

<SqlLogicTest id="reference/sql/functions/graph/similarity/fast_random_projection" />

### `k_nearest_neighbors` {#k_nearest_neighbors}

For every vertex the `top_k` others whose embeddings are the nearest to its own. The distance is 1 minus the cosine of the angle between the vectors with `cosine`, and the length of their difference with `euclidean`. The edges of the graph don't matter.

Every vertex is compared with every other, so the time grows with the square of their number. Vertices without an embedding are left out, and embeddings of different lengths are an error.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `embedding` | `FLOAT[]` | property `embedding` | The vector of a vertex |
| `top_k` | `BIGINT` | `10` | The most pairs for each source |
| `metric` | `TEXT` | `'cosine'` | How to measure the distance: `cosine` or `euclidean` |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `JSON` | A vertex |
| `target` | `JSON` | A vertex near to it |
| `distance` | `DOUBLE` | The distance between their vectors |

<SqlLogicTest id="reference/sql/functions/graph/similarity/k_nearest_neighbors" />
