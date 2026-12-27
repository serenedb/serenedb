---
title: Graph Centrality Functions
sidebar_label: Centrality
description: "Find the vertices and edges that matter most in a property graph: degree, PageRank, betweenness, closeness and other centrality functions in SQL."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Centrality functions measure how much a vertex or an edge matters. What that means depends on the question:

| Question | Functions |
| :--- | :--- |
| Who has the most connections? | [`degree`](#degree) |
| Whom do others point to, important ones more? | [`pagerank`](#pagerank), [`hubs_and_authorities`](#hubs_and_authorities) |
| Who matters to these vertices? | [`personalized_pagerank`](#personalized_pagerank) |
| Who should hear the news first? | [`vote_rank`](#vote_rank) |

They are called in [`GRAPH_TABLE`](../../select/graph-table.md) and also take the arguments `vertex_labels`, `edge_labels` and `result`, described in [Arguments](./index.md#arguments). The examples on this page use a graph of people who write messages to each other:

<SqlLogicTest id="reference/sql/functions/graph/centrality/social" />

## Connections {#connections}

### `degree` {#degree}

Counts the edges that end at a vertex, those that start there and both together, and adds up their weights in the same way. An edge from a vertex to itself counts as an incoming and as an outgoing one. A vertex without edges has zeros.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `weight` | expression | `1` | The weight of an edge |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `in_degree` | `BIGINT` | Edges that end at the vertex |
| `out_degree` | `BIGINT` | Edges that start at the vertex |
| `degree` | `BIGINT` | Both together |
| `weighted_in_degree` | `DOUBLE` | The weights of the edges that end at the vertex |
| `weighted_out_degree` | `DOUBLE` | The weights of the edges that start at the vertex |
| `weighted_degree` | `DOUBLE` | Both together |

<SqlLogicTest id="reference/sql/functions/graph/centrality/degree" />

## Importance {#importance}

### `pagerank` {#pagerank}

The share of time that a random walk along the edges spends at a vertex. After every step the walk goes on along an edge with the probability `damping`, along one with more weight more often, and otherwise it jumps to any vertex. From a vertex without outgoing edges it always jumps. So a vertex ranks high when many vertices or important ones point to it. The ranks add up to 1.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `damping` | `DOUBLE` | `0.85` | The probability of going on along an edge, between 0 and 1 |
| `iterations` | `BIGINT` | `100` | The most rounds to calculate |
| `tolerance` | `DOUBLE` | `1e-6` | Stop when the changes of all ranks in a round add up to less than this |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `rank` | `DOUBLE` | The share of time |

<SqlLogicTest id="reference/sql/functions/graph/centrality/pagerank" />

### `personalized_pagerank` {#personalized_pagerank}

[PageRank](#pagerank) from the point of view of some vertices: every jump leads to one of `sources`, so a vertex ranks high when they reach it easily, and one that they can't reach has 0. Without `sources` the jumps lead anywhere, as in `pagerank`. It is an error when `sources` holds for no vertex.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `sources` | condition |  | The vertices to which the walk jumps |
| `damping` | `DOUBLE` | `0.85` | The probability of going on along an edge, between 0 and 1 |
| `iterations` | `BIGINT` | `100` | The most rounds to calculate |
| `tolerance` | `DOUBLE` | `1e-6` | Stop when the changes of all ranks in a round add up to less than this |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `rank` | `DOUBLE` | The share of time |

<SqlLogicTest id="reference/sql/functions/graph/centrality/personalized_pagerank" />

### `hubs_and_authorities` {#hubs_and_authorities}

Two scores that depend on each other, an algorithm known as HITS: a good hub points to good authorities, and good hubs point to a good authority. Over all vertices each score adds up to 1. With `directed := false` both are the same. Only the most strongly linked part of a graph has scores above 0.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `iterations` | `BIGINT` | `100` | The most rounds to calculate |
| `tolerance` | `DOUBLE` | `1e-8` | Stop when the changes of all scores in a round add up to less than this |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `hub` | `DOUBLE` | How well the vertex points to authorities |
| `authority` | `DOUBLE` | How well hubs point to the vertex |

<SqlLogicTest id="reference/sql/functions/graph/centrality/hubs_and_authorities" />

### `vote_rank` {#vote_rank}

Elects the vertices from which news would spread best. In every round each vertex votes for the vertices that point to it, and the one with the most votes is elected. The votes of the vertices to which it points count less from then on, so the next one is found in another part of the graph. Among equals the first vertex wins, in the order of the vertex tables and their keys.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `vertices` | `BIGINT` |  | How many vertices to elect; without it, as many as get votes |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `rank` | `BIGINT` | 1 for the vertex that is elected first, `NULL` for one that isn't elected |

<SqlLogicTest id="reference/sql/functions/graph/centrality/vote_rank" />
