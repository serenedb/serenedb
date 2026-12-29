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
| Whom do others point to, important ones more? | [`pagerank`](#pagerank), [`article_rank`](#article_rank), [`eigenvector_centrality`](#eigenvector_centrality), [`katz_centrality`](#katz_centrality), [`hubs_and_authorities`](#hubs_and_authorities) |
| Who matters to these vertices? | [`personalized_pagerank`](#personalized_pagerank) |
| Who is near to all others? | [`closeness_centrality`](#closeness_centrality), [`harmonic_centrality`](#harmonic_centrality), [`eccentricity`](#eccentricity), [`local_reaching_centrality`](#local_reaching_centrality) |
| What do the shortest paths pass through? | [`betweenness_centrality`](#betweenness_centrality), [`edge_betweenness_centrality`](#edge_betweenness_centrality) |
| What would the graph lose? | [`laplacian_centrality`](#laplacian_centrality) |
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

### `article_rank` {#article_rank}

[PageRank](#pagerank) in which a link from a vertex with few links counts less. PageRank divides the rank that a vertex passes on by its outgoing weight, so a vertex that points to a single other one passes on all of it. Here the average outgoing weight of all vertices is added to that divisor. The ranks don't add up to 1.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `damping` | `DOUBLE` | `0.85` | The part of the rank that comes from other vertices, between 0 and 1 |
| `iterations` | `BIGINT` | `100` | The most rounds to calculate |
| `tolerance` | `DOUBLE` | `1e-6` | Stop when the ranks change by less than this in a round, on average |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `rank` | `DOUBLE` | The rank |

<SqlLogicTest id="reference/sql/functions/graph/centrality/article_rank" />

### `eigenvector_centrality` {#eigenvector_centrality}

The score of a vertex is proportional to the sum of the scores of the vertices that point to it, each times the weight of the edge: it is high when vertices with a high score point there. The squares of all scores add up to 1.

Only the most strongly connected part of a graph has scores above 0. In a directed graph with few cycles [`katz_centrality`](#katz_centrality) says more.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `iterations` | `BIGINT` | `100` | The most rounds to calculate |
| `tolerance` | `DOUBLE` | `1e-6` | Stop when the root of the summed squares of all changes in a round is less than this |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/centrality/eigenvector_centrality" />

### `katz_centrality` {#katz_centrality}

Counts the walks that end at a vertex, long ones less: a walk of `n` edges adds `attenuation` to the power of `n`, times the weights of its edges, and the vertex itself adds 1. So a vertex to which nothing points has a score too. When `attenuation` is so large that the sum would grow without end, an error says so.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `attenuation` | `DOUBLE` | `0.1` | How much an edge counts |
| `normalized` | `BOOLEAN` | `true` | Whether to scale the scores so that their squares add up to 1 |
| `iterations` | `BIGINT` | `1000` | The most rounds to calculate |
| `tolerance` | `DOUBLE` | `1e-6` | Stop when the scores change by less than this in a round, on average |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `weight` | expression | `1` | The weight of an edge |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/centrality/katz_centrality" />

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

### `laplacian_centrality` {#laplacian_centrality}

How much of the energy of the graph disappears with a vertex. The energy is the sum of the squared weighted degrees plus twice the squared weight of every pair of neighbors. The direction of the edges doesn't matter.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `normalized` | `BOOLEAN` | `true` | Whether to give the share of the whole energy instead of the amount; the share is `NULL` in a graph without energy |
| `weight` | expression | `1` | The weight of an edge |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The part of the energy that would be lost |

<SqlLogicTest id="reference/sql/functions/graph/centrality/laplacian_centrality" />

## Distances {#distances}

The functions of this section follow the shortest paths from every vertex, so their time grows with the number of vertices times the number of edges. On a large graph `samples` limits the work.

### `closeness_centrality` {#closeness_centrality}

How near a vertex is to the rest of the graph: the number of vertices that have a path to it, divided by the sum of their distances. A distance is the number of edges on a shortest path or, with `weight`, the sum of their weights. A vertex to which no path leads has 0.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `component_correction` | `BOOLEAN` | `true` | Whether to multiply the score by the share of all other vertices that have a path to the vertex, so that one in a small component doesn't look central |
| `samples` | `BIGINT` |  | Estimate the score from the distances of this many vertices, picked at random; for the only one it is `NULL` |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |
| `weight` | expression | `1` | The length of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/centrality/closeness_centrality" />

### `harmonic_centrality` {#harmonic_centrality}

The sum of `1 / distance` over the other vertices that have a path to a vertex. One without a path adds nothing, which makes the scores of a graph that isn't connected comparable. A distance is measured as in [`closeness_centrality`](#closeness_centrality), and one of 0 adds nothing.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `normalized` | `BOOLEAN` | `false` | Whether to divide the score by the number of other vertices |
| `samples` | `BIGINT` |  | Estimate the score from the distances of this many vertices, picked at random; for the only one it is `NULL` |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |
| `weight` | expression | `1` | The length of an edge, not negative |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/centrality/harmonic_centrality" />

### `eccentricity` {#eccentricity}

The distances from a vertex to the vertices that it reaches, in edges. Vertices that it doesn't reach aren't counted, and `reachable` tells how many it does.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `eccentricity` | `BIGINT` | The largest distance, 0 when the vertex reaches no other |
| `reachable` | `BIGINT` | How many other vertices the vertex reaches |
| `average_distance` | `DOUBLE` | The mean distance, `NULL` when the vertex reaches no other |

<SqlLogicTest id="reference/sql/functions/graph/centrality/eccentricity" />

### `local_reaching_centrality` {#local_reaching_centrality}

The share of the other vertices that a vertex reaches along the direction of the edges, `NULL` when there is no other vertex.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `samples` | `BIGINT` |  | Estimate the share from this many vertices, picked at random |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The share |

<SqlLogicTest id="reference/sql/functions/graph/centrality/local_reaching_centrality" />

### `betweenness_centrality` {#betweenness_centrality}

How much of the traffic between other vertices passes through a vertex. For every pair of other vertices, the share of their shortest paths that lead through the vertex is added up. The length of a path is the number of its edges. With `directed := false` a pair counts once, not once for each direction.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `normalized` | `BOOLEAN` | `true` | Whether to divide the score by the number of pairs |
| `samples` | `BIGINT` |  | Follow only the paths from this many vertices, picked at random, and scale the result up; for the only one it is `NULL` |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/centrality/betweenness_centrality" />

### `edge_betweenness_centrality` {#edge_betweenness_centrality}

[Betweenness](#betweenness_centrality) of an edge: how much of the traffic between all vertices passes over it. Parallel edges share the paths between their vertices. The edges with the highest scores are often the few that connect two communities.

| Argument | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `directed` | `BOOLEAN` | `true` | Whether an edge leads only from its source to its destination; with `false` it leads both ways |
| `normalized` | `BOOLEAN` | `true` | Whether to divide the score by the number of pairs |
| `samples` | `BIGINT` |  | Follow only the paths from this many vertices, picked at random, and scale the result up |
| `seed` | `BIGINT` | `0` | Another number gives another random choice, the same number the same one |

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `score` | `DOUBLE` | The score |

<SqlLogicTest id="reference/sql/functions/graph/centrality/edge_betweenness_centrality" />
