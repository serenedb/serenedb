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
| What must not fail? | [`bridges`](#bridges) |
| How is the graph as a whole? | [`density`](#density) |

The functions that give properties are called in [`GRAPH_TABLE`](../../select/graph-table.md), those that return one row for the graph in `FROM`. All of them also take the arguments `vertex_labels` and `edge_labels`, the former also `result`, described in [Arguments](./index.md#arguments).

Most examples on this page use a computer network:

<SqlLogicTest id="reference/sql/functions/graph/structure/network" />

## Weak points {#weak-points}

The direction of the edges doesn't matter to these functions.

### `bridges` {#bridges}

The edges without which the graph falls into more components: each is the only connection between its two sides.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `is_bridge` | `BOOLEAN` | Whether the edge is one |

<SqlLogicTest id="reference/sql/functions/graph/structure/bridges" />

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
