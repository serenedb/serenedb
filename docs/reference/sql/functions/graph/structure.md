---
title: Graph Structure Functions
sidebar_label: Structure
description: "Cycles, topological order, bridges, articulation points, matchings, cliques, covers and colorings of a property graph in SQL."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Structure functions look at the shape of a graph: its cycles and orders, the places where it is weak, and choices of vertices or edges that don't get in each other's way.

| Question | Functions |
| :--- | :--- |
| In which order can things be done? | [`topological_order`](#topological_order) |
| Are there cycles, and where? | [`has_cycle`](#has_cycle), [`cycles`](#cycles) |
| What must not fail? | [`articulation_points`](#articulation_points), [`bridges`](#bridges), [`biconnected_components`](#biconnected_components) |
| Who gets what? | [`bipartite_matching`](#bipartite_matching), [`maximal_matching`](#maximal_matching) |
| What can happen at the same time? | [`vertex_coloring`](#vertex_coloring), [`maximal_independent_set`](#maximal_independent_set) |
| Which vertices see every edge? | [`vertex_cover`](#vertex_cover) |
| Which vertices are all connected to each other? | [`large_clique`](#large_clique) |
| How is the graph as a whole? | [`density`](#density), [`degree_assortativity`](#degree_assortativity) |

The functions that give properties are called in [`GRAPH_TABLE`](../../select/graph-table.md), those that return one row for the graph in `FROM`. All of them also take the arguments `vertex_labels` and `edge_labels`, the former also `result`, described in [Arguments](./index.md#arguments).

Most examples on this page use a computer network:

<SqlLogicTest id="reference/sql/functions/graph/structure/network" />

## Orders and cycles {#orders-and-cycles}

### `topological_order` {#topological_order}

An order in which every edge leads to a later vertex, such as the order in which to build packages that need each other. Vertices of the same level don't depend on each other.

A vertex that lies on a cycle or can be reached from one has no place in such an order, so both results are `NULL`.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `level` | `BIGINT` | The number of edges on the longest path that ends at the vertex, 0 when no edge does |
| `position` | `BIGINT` | The place in the order, from 1: by level, then in the order of the vertex tables and their keys |

In this graph an edge leads from a package to the one that needs it:

<SqlLogicTest id="reference/sql/functions/graph/structure/topological_order_data" />

<SqlLogicTest id="reference/sql/functions/graph/structure/topological_order" />

### `cycles` {#cycles}

Whether a vertex lies on a cycle: a path along the edges that leads from it back to itself. An edge from a vertex to itself is a cycle, and so are two edges in opposite directions.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `on_cycle` | `BOOLEAN` | Whether the vertex lies on a cycle |

<SqlLogicTest id="reference/sql/functions/graph/structure/cycles" />

### `has_cycle` {#has_cycle}

Whether the graph has a [cycle](#cycles) at all.

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `has_cycle` | `BOOLEAN` | Whether there is a cycle |

<SqlLogicTest id="reference/sql/functions/graph/structure/has_cycle" />

## Weak points {#weak-points}

The direction of the edges doesn't matter to these functions.

### `articulation_points` {#articulation_points}

The vertices without which the graph falls into more components, because others are connected only through them.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `is_articulation_point` | `BOOLEAN` | Whether the vertex is one |

<SqlLogicTest id="reference/sql/functions/graph/structure/articulation_points" />

### `bridges` {#bridges}

The edges without which the graph falls into more components: each is the only connection between its two sides.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `is_bridge` | `BOOLEAN` | Whether the edge is one |

<SqlLogicTest id="reference/sql/functions/graph/structure/bridges" />

### `biconnected_components` {#biconnected_components}

Two edges get the same number when a cycle that passes no vertex twice runs through both, so any vertex of such a component can fail without cutting the others off from each other. A [bridge](#bridges) is a component of its own. A vertex can belong to several components; those that do are the [articulation points](#articulation_points).

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `component` | `BIGINT` | The number of the component |

<SqlLogicTest id="reference/sql/functions/graph/structure/biconnected_components" />

## Matchings {#matchings}

### `bipartite_matching` {#bipartite_matching}

Chooses as many edges as possible so that no two of them share a vertex, in a graph whose edges lead from one side to the other, such as from people to the shifts they can work. A vertex with both outgoing and incoming edges is an error. Often several choices have the largest size, and one of them is returned.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `in_matching` | `BOOLEAN` | Whether the edge is chosen |

<SqlLogicTest id="reference/sql/functions/graph/structure/bipartite_matching_data" />

<SqlLogicTest id="reference/sql/functions/graph/structure/bipartite_matching" />

### `maximal_matching` {#maximal_matching}

Chooses edges of any graph so that no two of them share a vertex and no further edge can join. It takes the edges in a random order and keeps every one whose two vertices are still free, so the result is not always the largest possible matching, but has at least half as many edges. The direction of the edges doesn't matter.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `in_matching` | `BOOLEAN` | Whether the edge is chosen |

<SqlLogicTest id="reference/sql/functions/graph/structure/maximal_matching" />

## Choices of vertices {#choices-of-vertices}

The direction of the edges doesn't matter to these functions, and edges from a vertex to itself are left out unless the text says otherwise.

### `vertex_coloring` {#vertex_coloring}

Gives every vertex a color, a number from 0, so that no edge connects two vertices of the same color. A color stands for something that neighbors can't share, such as the time slot of exams with common students or the frequency of radio masts. The vertices with the most neighbors get their colors first. The function needs at most one color more than the largest number of neighbors, but not always the fewest possible.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `color` | `BIGINT` | The number of the color |

<SqlLogicTest id="reference/sql/functions/graph/structure/vertex_coloring" />

### `maximal_independent_set` {#maximal_independent_set}

Chooses vertices of which no two are connected by an edge, so that no further vertex can join. It takes the vertices in a random order and keeps every one without a neighbor among those already chosen, so the set is not always the largest possible.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `in_set` | `BOOLEAN` | Whether the vertex is chosen |

<SqlLogicTest id="reference/sql/functions/graph/structure/maximal_independent_set" />

### `vertex_cover` {#vertex_cover}

Chooses vertices so that every edge has at least one of them, such as the machines on which to watch all cables. The choice has at most twice as many vertices as the smallest one, and none of them can be left out. A vertex with an edge to itself is always chosen.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `in_cover` | `BOOLEAN` | Whether the vertex is chosen |

<SqlLogicTest id="reference/sql/functions/graph/structure/vertex_cover" />

### `large_clique` {#large_clique}

Finds a large set of vertices that are all connected to each other and that no further vertex can join. It is often the largest one, but that isn't certain.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `in_clique` | `BOOLEAN` | Whether the vertex belongs to the set |

<SqlLogicTest id="reference/sql/functions/graph/structure/large_clique" />

## The whole graph {#the-whole-graph}

### `density` {#density}

The number of edges divided by the number of pairs of different vertices: 0 without edges and 1 when every pair has an edge. With `directed := false` a pair counts once, not once for each direction. Parallel edges and edges from a vertex to itself count too, so they can bring the density above 1.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `density` | `DOUBLE` | The density, 0 for a graph with fewer than two vertices |

<SqlLogicTest id="reference/sql/functions/graph/structure/density" />

### `degree_assortativity` {#degree_assortativity}

Whether edges connect vertices with similar numbers of edges: the correlation of the out-degree at the source of an edge with the in-degree at its destination, over all edges. A value near 1 means that vertices with many edges are connected to each other, one near -1 that they are connected to vertices with few. With `directed := false` it is the correlation of the degrees at both ends. `NULL` when the degrees on one side are all equal.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge; a degree is the sum of the weights |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `assortativity` | `DOUBLE` | The correlation, between -1 and 1 |

<SqlLogicTest id="reference/sql/functions/graph/structure/degree_assortativity" />
