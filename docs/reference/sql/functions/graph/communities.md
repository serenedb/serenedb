---
title: Graph Community Functions
sidebar_label: Communities
description: "Find groups in a property graph with SQL: connected components, Louvain, Leiden, Infomap, label propagation, k-cores, triangles, clustering and modularity."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Community functions find groups of vertices, and measure how close a group or a whole graph holds together:

| Question | Functions |
| :--- | :--- |
| Which vertices are connected at all? | [`connected_components`](#connected_components), [`strongly_connected_components`](#strongly_connected_components) |
| Which vertices have more to do with each other than with the rest? | [`louvain`](#louvain), [`leiden`](#leiden), [`infomap`](#infomap), [`label_propagation`](#label_propagation), [`girvan_newman`](#girvan_newman) |
| How good is a division into groups? | [`modularity`](#modularity), [`conductance`](#conductance) |
| Who belongs to the dense core? | [`core_number`](#core_number) |
| Do the neighbors of a vertex know each other? | [`triangle_count`](#triangle_count), [`local_clustering_coefficient`](#local_clustering_coefficient), [`average_clustering`](#average_clustering), [`transitivity`](#transitivity) |

The functions that give properties are called in [`GRAPH_TABLE`](../../select/graph-table.md), those that return one row for the graph in `FROM`. All of them also take the arguments `vertex_labels` and `edge_labels`, the former also `result`, described in [Arguments](./index.md#arguments). The examples on this page use a graph of people who write messages to each other:

<SqlLogicTest id="reference/sql/functions/graph/communities/social" />

## Components {#components}

### `connected_components` {#connected_components}

Vertices that some path connects, whatever the direction of its edges, get the same number. A vertex without edges is a component of its own.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `component` | `BIGINT` | The number of the component |

<SqlLogicTest id="reference/sql/functions/graph/communities/connected_components" />

### `strongly_connected_components` {#strongly_connected_components}

Two vertices get the same number when a path along the edges leads from each of them to the other. A vertex that lies on no cycle is a component of its own.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `component` | `BIGINT` | The number of the component |

<SqlLogicTest id="reference/sql/functions/graph/communities/strongly_connected_components" />

## Communities {#communities}

These functions look for groups with many edges inside and few to the outside. None of them needs the number of groups in advance, and each gives a good division, not necessarily the best one. The same graph always gets the same division.

### `louvain` {#louvain}

Finds the groups with the Louvain method, which raises the [modularity](#modularity). Every vertex starts alone and moves to the community of a neighbor as long as that raises the modularity. Then every community becomes one vertex of a smaller graph, and the same starts again until nothing moves.

Communities can fall apart into parts that no edge connects; [`leiden`](#leiden) prevents that.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `resolution` | `DOUBLE` | `1.0` | A higher value gives more and smaller communities |
| `tolerance` | `DOUBLE` | `1e-4` | Stop moving vertices when a round raises the modularity by no more than this |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `community` | `BIGINT` | The number of the community |
| `levels` | `BIGINT[]` | The communities after each step, from the smallest to the final ones; empty when no vertices were put together |

<SqlLogicTest id="reference/sql/functions/graph/communities/louvain" />

### `leiden` {#leiden}

Finds the groups with the Leiden method, which improves on [`louvain`](#louvain): before the communities become the vertices of a smaller graph, each is split and put together again along its own edges. So every community is connected, and the division is often better.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `resolution` | `DOUBLE` | `1.0` | A higher value gives more and smaller communities |
| `iterations` | `BIGINT` | `2` | How often to start again with the communities found so far; 0 leaves every vertex alone |
| `tolerance` | `DOUBLE` | `1e-4` | Stop moving vertices when a round raises the modularity by no more than this |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `community` | `BIGINT` | The number of the community |

<SqlLogicTest id="reference/sql/functions/graph/communities/leiden" />

### `infomap` {#infomap}

Finds the groups in which a random walk along the edges stays for long. It looks for the division with which such a walk can be described in the fewest bits, where [`louvain`](#louvain) and [`leiden`](#leiden) compare the edges with chance. An edge is walked both ways, whatever its direction.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `tolerance` | `DOUBLE` | `1e-4` | Stop moving vertices when a round saves no more than this many bits per step |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `community` | `BIGINT` | The number of the community |

<SqlLogicTest id="reference/sql/functions/graph/communities/infomap" />

### `label_propagation` {#label_propagation}

Every vertex starts with a label of its own, and in every round all vertices at once take the label that is the most frequent among their neighbors, the smallest one of several. It is the fastest of these functions and gives the roughest groups. The algorithm is the CDLP of the LDBC Graphalytics benchmark.

An edge counts for both of its vertices, so two vertices with an edge in each direction count each other twice. Labels can swap back and forth forever, so more rounds don't always settle them.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `iterations` | `BIGINT` | `10` | The number of rounds; fewer when no label changes anymore |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `community` | `BIGINT` | The number of the community |

<SqlLogicTest id="reference/sql/functions/graph/communities/label_propagation" />

### `girvan_newman` {#girvan_newman}

Finds the groups with the method of Girvan and Newman: the edge that lies on the most shortest paths is removed again and again, so the graph falls apart into more and more communities. The result is the division with the highest [modularity](#modularity) on the way. The direction of the edges doesn't matter.

Every removal follows the shortest paths between all vertices again, so this function suits small graphs only.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `communities` | `BIGINT` |  | Stop at the first division with at least this many communities |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `community` | `BIGINT` | The number of the community |

<SqlLogicTest id="reference/sql/functions/graph/communities/girvan_newman" />

### `core_number` {#core_number}

The largest `k` for which a vertex belongs to a `k`-core: a part of the graph in which every vertex has at least `k` neighbors inside the part. The direction of the edges doesn't matter, and a vertex without edges has 0.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `core` | `BIGINT` | The largest `k` |

<SqlLogicTest id="reference/sql/functions/graph/communities/core_number" />

## Quality of a division {#quality-of-a-division}

### `modularity` {#modularity}

How much more weight lies inside the communities than chance would put there, between -0.5 and 1. A value above about 0.3 usually means that the communities are real. `NULL` for a graph without edges.

A vertex without a community counts as a community of its own.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `community` | expression | property `community` | The community of a vertex, a value of any type |
| `resolution` | `DOUBLE` | `1.0` | The weight of chance: above 1, large communities count as worse |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `modularity` | `DOUBLE` | The modularity of the division |

The communities that `louvain` finds, compared with a division by a column:

<SqlLogicTest id="reference/sql/functions/graph/communities/modularity" />

### `conductance` {#conductance}

How strongly a community is tied to the rest of the graph: the weight of the edges that leave it, divided by the weight of all edge ends inside it, or outside it if that is less. 0 means no edge to the outside, 1 no edge inside. The direction of the edges doesn't matter. Every vertex of a community has the same value, which is `NULL` for a community without edges and for one that holds all edges of the graph.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `community` | expression | property `community` | The community of a vertex, a value of any type |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `conductance` | `DOUBLE` | The conductance of the community of the vertex |

<SqlLogicTest id="reference/sql/functions/graph/communities/conductance" />

## Triangles and clustering {#triangles-and-clustering}

### `triangle_count` {#triangle_count}

In how many triangles a vertex is: pairs of its neighbors that are neighbors of each other. The direction of the edges doesn't matter, and parallel edges count once. The graph has a third of the sum over all vertices.

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `triangles` | `BIGINT` | The number of triangles |

<SqlLogicTest id="reference/sql/functions/graph/communities/triangle_count" />

### `local_clustering_coefficient` {#local_clustering_coefficient}

How close the neighbors of a vertex are to being all connected to each other, from 0 to 1: the triangles through the vertex, divided by those that its neighbors could form. A vertex with fewer than two neighbors has 0.

With `directed := true`, each way to choose one edge for every side of a triangle counts, so two neighbors that point to each other count more than two connected one way.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether the direction of the edges counts |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `coefficient` | `DOUBLE` | The coefficient |

<SqlLogicTest id="reference/sql/functions/graph/communities/local_clustering_coefficient" />

### `average_clustering` {#average_clustering}

The mean of [`local_clustering_coefficient`](#local_clustering_coefficient) over all vertices, `NULL` for a graph without vertices.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether the direction of the edges counts |

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `average_clustering` | `DOUBLE` | The mean |

<SqlLogicTest id="reference/sql/functions/graph/communities/average_clustering" />

### `transitivity` {#transitivity}

The share of the pairs of neighbors of a common vertex that are neighbors of each other, over the whole graph: three times the number of triangles, divided by the number of paths of two edges. The direction of the edges doesn't matter. Unlike in [`average_clustering`](#average_clustering), vertices with many neighbors count more. 0 for a graph without a path of two edges.

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `transitivity` | `DOUBLE` | The share |

<SqlLogicTest id="reference/sql/functions/graph/communities/transitivity" />
