---
title: Graph Generators
sidebar_label: Generators
description: "Generate random, small-world, scale-free and Kronecker graphs in SQL, to test graph queries and functions on data of any size."
sidebar_position: 6
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Generators are table functions that return the edges of a random graph: test data of any size for graph queries. The vertices are the numbers from 0, and every row is an edge from `source` to `target`. The same arguments give the same graph, and another `seed` another one.

| Graph | Function |
| :--- | :--- |
| Every edge is equally likely | [`random_graph`](#random_graph) |
| A few vertices have very many edges, as in social networks and on the web | [`preferential_attachment_graph`](#preferential_attachment_graph), [`kronecker_graph`](#kronecker_graph) |
| Neighbors know each other, and a few shortcuts keep all distances short | [`small_world_graph`](#small_world_graph) |

To query such a graph with [`GRAPH_TABLE`](../../select/graph-table.md) and the other graph functions, store it in tables:

<SqlLogicTest id="reference/sql/functions/graph/generators/generated_graph" />

<SqlLogicTest id="reference/sql/functions/graph/generators/generated_graph_query" />

## Functions {#functions}

### `random_graph` {#random_graph}

The random graph of Erdős and Rényi. With `edges`, it has exactly that many, and every graph of this size is equally likely. With `probability`, every pair of vertices is joined with that probability. One of the two has to be given. No edge leads from a vertex to itself and none appears twice.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `vertices` | `BIGINT` | required | The number of vertices |
| `edges` | `BIGINT` |  | The number of edges |
| `probability` | `DOUBLE` |  | The probability of every edge, between 0 and 1 |
| `directed` | `BOOLEAN` | `false` | Whether two vertices can be joined in both directions; with `false`, `source` is always the smaller number |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `BIGINT` | The source of the edge |
| `target` | `BIGINT` | Its destination |

<SqlLogicTest id="reference/sql/functions/graph/generators/random_graph" />

### `small_world_graph` {#small_world_graph}

The small-world graph of Watts and Strogatz. It starts as a ring in which every vertex is joined to its `degree` nearest ones, half of them on each side. Then every edge moves its target to a random vertex with the given probability. No edge leads from a vertex to itself and no pair is joined twice.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `vertices` | `BIGINT` | required | The number of vertices |
| `degree` | `BIGINT` | required | The number of neighbors of a vertex in the ring, an even number |
| `probability` | `DOUBLE` | required | The probability that an edge moves, between 0 and 1 |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `BIGINT` | The source of the edge |
| `target` | `BIGINT` | Its destination |

<SqlLogicTest id="reference/sql/functions/graph/generators/small_world_graph" />

### `preferential_attachment_graph` {#preferential_attachment_graph}

The graph of Barabási and Albert. It starts as a star, and every further vertex is joined to `edges_per_vertex` earlier ones, those with more edges being more likely. So the graph is connected, and the oldest vertices tend to have the most edges.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `vertices` | `BIGINT` | required | The number of vertices |
| `edges_per_vertex` | `BIGINT` | required | The number of edges that each vertex after the first ones adds |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `BIGINT` | The newer vertex |
| `target` | `BIGINT` | The older vertex |

<SqlLogicTest id="reference/sql/functions/graph/generators/preferential_attachment_graph" />

### `kronecker_graph` {#kronecker_graph}

The Kronecker graph (R-MAT) of the Graph500 benchmark, with `2^scale` vertices and `2^scale * edges_per_vertex` edges. It has a few vertices with very many edges and many without any. As in the benchmark, edges can appear more than once and lead from a vertex to itself.

`a`, `b`, `c` and the rest up to 1 are the probabilities with which an edge falls into each quarter of the adjacency matrix, into each quarter of that quarter, and so on.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `scale` | `BIGINT` | required | The logarithm of the number of vertices to the base 2 |
| `edges_per_vertex` | `BIGINT` | `16` | The number of edges divided by the number of vertices |
| `a` | `DOUBLE` | `0.57` | The probability that both ends lie in the first half |
| `b` | `DOUBLE` | `0.19` | The probability that only the target lies in the second half |
| `c` | `DOUBLE` | `0.19` | The probability that only the source lies in the second half |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `BIGINT` | The source of the edge |
| `target` | `BIGINT` | Its destination |

<SqlLogicTest id="reference/sql/functions/graph/generators/kronecker_graph" />
