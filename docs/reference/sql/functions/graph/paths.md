---
title: Graph Path Functions
sidebar_label: Paths
description: "Shortest and longest paths, distances, maximum flow, minimum cut, spanning trees, random walks and round trips over a property graph in SQL."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Path functions follow the edges of a graph: they find shortest and longest paths, flows, spanning trees and round trips.

| Question | Functions |
| :--- | :--- |
| How far is everything from here? | [`shortest_paths`](#shortest_paths) |
| How far is everything from everything? | [`all_pairs_shortest_paths`](#all_pairs_shortest_paths), [`distance_measures`](#distance_measures) |
| Which ways lead from one vertex to another? | [`k_shortest_paths`](#k_shortest_paths) |
| How much can pass, and where is the bottleneck? | [`maximum_flow`](#maximum_flow), [`minimum_cut`](#minimum_cut) |
| How to connect everything, or visit everything? | [`minimum_spanning_forest`](#minimum_spanning_forest), [`traveling_salesman`](#traveling_salesman) |
| What takes the longest? | [`longest_path`](#longest_path) |
| Does going round in circles pay off? | [`negative_cycle`](#negative_cycle) |
| Where does a random traveler get to? | [`random_walks`](#random_walks) |

The functions that give properties are called in [`GRAPH_TABLE`](../../select/graph-table.md), those that return rows in `FROM`. All of them also take the arguments `vertex_labels` and `edge_labels`, the former also `result`, described in [Arguments](./index.md#arguments).

A [path pattern](../../select/graph-table.md#paths) with `ANY SHORTEST` or `ANY CHEAPEST` also finds shortest paths. It reads every element of the path and can restrict the edges, while the functions on this page calculate the distances to all vertices at once.

Most examples on this page use a graph of cities and the roads between them, with the length and the number of lanes of each road:

<SqlLogicTest id="reference/sql/functions/graph/paths/road_map" />

## Shortest paths {#shortest-paths}

### `shortest_paths` {#shortest_paths}

The distance to every vertex from the nearest of some start vertices: the smallest sum of weights along a path, or the number of edges without `weight`. All results are `NULL` for a vertex that no start vertex reaches.

`previous_vertex` and `previous_edge` are the last vertex and the last edge before the vertex on its shortest path, so following them leads back to the start. Of several shortest paths the one with the fewest edges counts.

Weights can be negative. A cycle of edges whose weights add up to less than 0 is an error when a start vertex reaches it, since going round it makes every path shorter; with `directed := false` a single edge with a negative weight is such a cycle.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `sources` | condition | required | The vertices from which the paths start |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `max_distance` | `DOUBLE` |  | Leave out vertices that are farther away |
| `weight` | expression | `1` | The length of an edge |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `distance` | `DOUBLE` | The distance from the nearest start vertex |
| `previous_vertex` | `JSON` | The last vertex before this one, `NULL` where the path starts |
| `previous_edge` | `JSON` | The last edge before this vertex, `NULL` where the path starts |

<SqlLogicTest id="reference/sql/functions/graph/paths/shortest_paths" />

### `all_pairs_shortest_paths` {#all_pairs_shortest_paths}

The distance between every two vertices of which one reaches the other, as in [`shortest_paths`](#shortest_paths). Every vertex reaches itself at the distance 0. The result can have as many rows as the square of the number of vertices, so a large graph needs a `max_distance`.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `max_distance` | `DOUBLE` |  | Leave out pairs that are farther apart |
| `weight` | expression | `1` | The length of an edge |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `source` | `JSON` | The vertex where the path starts |
| `target` | `JSON` | The vertex where it ends |
| `distance` | `DOUBLE` | The distance |

<SqlLogicTest id="reference/sql/functions/graph/paths/all_pairs_shortest_paths" />

### `distance_measures` {#distance_measures}

The distances of the whole graph, in edges. Only pairs of vertices with a path between them count, and `connected` tells whether all of them have one. When it is false, a vertex that reaches little makes `radius` small.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `diameter` | `BIGINT` | The largest distance between two vertices |
| `radius` | `BIGINT` | How far the farthest vertex is from the vertex that lies best, the smallest [eccentricity](./centrality.md#eccentricity) |
| `average_distance` | `DOUBLE` | The mean distance between two different vertices, `NULL` without a path |
| `connected` | `BOOLEAN` | Whether every vertex reaches every other |

<SqlLogicTest id="reference/sql/functions/graph/paths/distance_measures" />

### `k_shortest_paths` {#k_shortest_paths}

The `k` shortest paths from one vertex to another that pass no vertex twice, with one row for every vertex on them. There are fewer paths when no more exist, and no rows when no path leads to the target. Of paths of the same length the one with fewer edges comes first. Two paths that use different ones of parallel edges are different paths.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `source` | condition | required | The vertex where the paths start; the condition must hold for exactly one |
| `target` | condition | required | The vertex where they end; the condition must hold for exactly one |
| `k` | `BIGINT` | required | How many paths to find |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The length of an edge, not negative |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `path` | `BIGINT` | The number of the path, 1 for the shortest |
| `position` | `BIGINT` | The place of the vertex on the path, 0 for the source |
| `vertex` | `JSON` | The vertex |
| `edge` | `JSON` | The edge that leads to the vertex, `NULL` for the source |
| `distance` | `DOUBLE` | The length of the path up to the vertex |

<SqlLogicTest id="reference/sql/functions/graph/paths/k_shortest_paths" />

## Flows {#flows}

### `maximum_flow` {#maximum_flow}

The largest possible flow from one vertex to another, when the weight of an edge is how much can pass through it. The function tells how much of the flow passes through each edge, and the flow as a whole is the sum over the edges that leave the source. Several flows can be the largest, and one of them is returned; with whole numbers as weights it consists of whole numbers.

With `directed := false` an edge carries its weight in either direction, and a negative flow runs from its destination to its source. A weight of `Infinity` stands for an edge without a limit; a path of only such edges from the source to the target is an error.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `source` | condition | required | The vertex where the flow starts; the condition must hold for exactly one |
| `target` | condition | required | The vertex where it ends; the condition must hold for exactly one |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | How much can pass through an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `flow` | `DOUBLE` | How much of the flow passes through the edge |

<SqlLogicTest id="reference/sql/functions/graph/paths/maximum_flow" />

### `minimum_cut` {#minimum_cut}

Finds the bottleneck between two vertices: the edges with the smallest sum of weights without which the target can't be reached. That sum is also the largest possible flow. The function divides the vertices into two sides, and the edges of the cut are those that lead from the side of the source to the other one. Of several smallest cuts the one with the most vertices on the side of the source is returned.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `source` | condition | required | The vertex on one side; the condition must hold for exactly one |
| `target` | condition | required | The vertex on the other side; the condition must hold for exactly one |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | How much can pass through an edge, not negative; an edge with `Infinity` is never cut |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `source_side` | `BOOLEAN` | Whether the vertex is on the side of the source |

<SqlLogicTest id="reference/sql/functions/graph/paths/minimum_cut" />

## Connecting and visiting everything {#connecting-and-visiting-everything}

### `minimum_spanning_forest` {#minimum_spanning_forest}

The edges that connect everything the graph connects with the smallest possible sum of weights. The direction of the edges doesn't matter. A graph of several components gets a tree for each. For the largest sum, negate the weights.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `weight` | expression | `1` | The cost of an edge |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `in_forest` | `BOOLEAN` | Whether the edge belongs to the forest |

<SqlLogicTest id="reference/sql/functions/graph/paths/minimum_spanning_forest" />

### `traveling_salesman` {#traveling_salesman}

A round trip along the edges that visits every vertex. It is at most twice as long as the shortest one. The direction of the edges doesn't matter. Where no edge joins two vertices, the trip can pass a vertex more than once. A graph that isn't connected is an error.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `source` | condition |  | The vertex where the trip starts and ends, by default the first one in the order of the vertex tables and their keys |
| `weight` | expression | `1` | The length of an edge, not negative |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `position` | `BIGINT` | The place on the trip, 0 for the start; the last row is the start again |
| `vertex` | `JSON` | The vertex |
| `distance` | `DOUBLE` | The length of the trip up to the vertex |

<SqlLogicTest id="reference/sql/functions/graph/paths/traveling_salesman" />

## Longest paths {#longest-paths}

### `longest_path` {#longest_path}

The longest path that ends at a vertex, wherever it starts: the largest sum of weights, or the number of edges without `weight`. A path can be the vertex alone, so a distance is never negative. All results are `NULL` for a vertex that lies on a cycle or can be reached from one, since its paths have no longest one.

`previous_vertex` and `previous_edge` are the last vertex and the last edge before the vertex on that path.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `weight` | expression | `1` | The length of an edge |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `distance` | `DOUBLE` | The length of the longest path |
| `previous_vertex` | `JSON` | The last vertex before this one, `NULL` where the path starts |
| `previous_edge` | `JSON` | The last edge before this vertex, `NULL` where the path starts |

In a project plan, where tasks lead from one milestone to the next, it gives the earliest day on which a milestone can be reached, and the task that it waits for:

<SqlLogicTest id="reference/sql/functions/graph/paths/longest_path_data" />

<SqlLogicTest id="reference/sql/functions/graph/paths/longest_path" />

### `negative_cycle` {#negative_cycle}

Finds a cycle whose weights add up to less than 0, if the graph has one. `position` numbers its edges in the order in which the cycle runs, and is `NULL` for all others; when it is `NULL` everywhere, there is no such cycle. Of several cycles one is returned, not necessarily the one with the smallest sum.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `weight` | expression | `1` | The weight of an edge |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `position` | `BIGINT` | The place of the edge in the cycle, from 1 |

Among exchange rates, such a cycle is a series of trades that ends with more money than it started with. A sum of logarithms stands for the product of the rates, and the minus sign turns a gain into a negative sum:

<SqlLogicTest id="reference/sql/functions/graph/paths/negative_cycle_data" />

<SqlLogicTest id="reference/sql/functions/graph/paths/negative_cycle" />

## Random walks {#random-walks}

### `random_walks` {#random_walks}

Walks along random edges, with one row for every vertex that they visit. A walk goes on along an outgoing edge, one with more weight more often, and ends early at a vertex without any. Such walks are samples of a large graph and the input of embeddings such as node2vec, whose parameters `p` and `q` are `return_factor` and `in_out_factor`.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `sources` | condition |  | The vertices where walks start; without it, every vertex |
| `walks_per_vertex` | `BIGINT` | `10` | How many walks start at a vertex |
| `steps` | `BIGINT` | `80` | The most steps of a walk |
| `return_factor` | `DOUBLE` | `1.0` | Above 1, a walk turns straight back less often, below 1 more often |
| `in_out_factor` | `DOUBLE` | `1.0` | Above 1, a walk stays near the vertex where it was before, below 1 it moves away |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |
| `weight` | expression | `1` | How often a walk takes an edge, compared with the others of the vertex; not negative |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `walk` | `BIGINT` | The number of the walk, from 1 |
| `position` | `BIGINT` | The place of the vertex on the walk, 0 for the start |
| `vertex` | `JSON` | The vertex |

<SqlLogicTest id="reference/sql/functions/graph/paths/random_walks" />
