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
