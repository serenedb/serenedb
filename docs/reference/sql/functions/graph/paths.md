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
| How to connect everything, or visit everything? | [`minimum_spanning_forest`](#minimum_spanning_forest) |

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
