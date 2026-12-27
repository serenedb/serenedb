---
title: Graph Functions
sidebar_label: Overview
description: "Rank vertices, find communities and shortest paths, and measure a property graph with functions that you call in GRAPH_TABLE and FROM."
sidebar_position: 24
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A graph function runs an algorithm over a [property graph](../../statements/create-property-graph.md). Its first argument is the graph, and what it returns decides where it is called:

- A function that gives properties to the vertices or the edges stands in the place of the graph in [`GRAPH_TABLE`](../../select/graph-table.md). The pattern reads its results like any other property.
- A function that returns rows -- a number about the whole graph, pairs of vertices or paths -- stands in the `FROM` clause.

| Page | What the functions find |
| :--- | :--- |
| [Centrality](./centrality.md) | The vertices and edges that matter most |
| [Communities](./communities.md) | Groups of vertices, and how well a grouping fits the graph |
| [Paths](./paths.md) | Shortest and longest paths, flows, spanning trees, walks and round trips |
| [Structure](./structure.md) | Cycles, orders, weak points, matchings, covers and colorings |
| [Similarity](./similarity.md) | Vertices that are alike, missing edges and embeddings |
| [Generators](./generators.md) | Random graphs to test with |

## Calling graph functions {#calling-graph-functions}

The examples query this graph of people who write messages to each other and work for firms:

```sql
CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, city TEXT);
CREATE TABLE firms (title TEXT PRIMARY KEY);
CREATE TABLE writes (
    sender INTEGER REFERENCES people (id),
    receiver INTEGER REFERENCES people (id),
    messages INTEGER,
    PRIMARY KEY (sender, receiver)
);
CREATE TABLE works_for (
    person INTEGER REFERENCES people (id),
    firm TEXT REFERENCES firms (title),
    PRIMARY KEY (person, firm)
);
CREATE PROPERTY GRAPH social
    VERTEX TABLES (people LABEL person, firms LABEL firm)
    EDGE TABLES (
        writes
            SOURCE KEY (sender) REFERENCES people (id)
            DESTINATION KEY (receiver) REFERENCES people (id),
        works_for
            SOURCE KEY (person) REFERENCES people (id)
            DESTINATION KEY (firm) REFERENCES firms (title)
    );
```

### In GRAPH_TABLE {#in-graph_table}

[`pagerank`](./centrality.md#pagerank) gives every vertex the property `rank`:

<SqlLogicTest id="reference/sql/functions/graph/index/pagerank" />

The results can be read wherever the pattern reads a property: in a `WHERE`, over the steps of a path, in an aggregate. A function that gives properties to the edges is called the same way:

<SqlLogicTest id="reference/sql/functions/graph/index/bridges" />

### In FROM {#in-from}

[`density`](./structure.md#density) returns one row for the whole graph, [`node_similarity`](./similarity.md#node_similarity) one row for every pair of vertices that are alike:

<SqlLogicTest id="reference/sql/functions/graph/index/density" />

<SqlLogicTest id="reference/sql/functions/graph/index/node_similarity" />

`source` and `target` are the identifiers that [`element_id`](../../select/graph-table.md#element-and-path-functions) gives for a vertex: `JSON` with the vertex table and the key of the row. The key leads back to the row:

<SqlLogicTest id="reference/sql/functions/graph/index/node_similarity_names" />

### On the result of another function {#on-the-result-of-another-function}

A function that gives properties to the graph can take the place of the graph in another call. The outer function and the pattern see the graph with these properties:

<SqlLogicTest id="reference/sql/functions/graph/index/modularity" />

## Arguments {#arguments}

Arguments follow the graph by position or by name. Every function has arguments of its own, listed on its page with their defaults, and takes these by name:

| Argument | Functions | Meaning |
| :--- | :--- | :--- |
| `vertex_labels` | all | The vertices that take part: a label or a list of labels, such as `person` or `[person, firm]` |
| `edge_labels` | all | The edges that take part: a label or a list of labels |
| `weight` | those that use weights | The weight of an edge: an expression over its properties |
| `result` | those that give properties | Other names for the properties: a name, or a list with a name for each |

Labels and the names in `result` are written without quotes.

### Which elements take part {#which-elements-take-part}

- Without `vertex_labels` and `edge_labels`, all vertices and all edges take part.
- With `edge_labels` alone, the edges with one of the labels take part, and all vertices of the tables that they connect.
- With `vertex_labels` alone, the vertices with one of the labels take part, and the edges between them.
- With both, the vertices with one of the first and, of the edges between them, those with one of the second.

An element that doesn't take part has `NULL` for every result.

To let only some rows of a table take part, create the graph over a view of it.

### Weights {#weights}

`weight` is an expression over the properties of the edges, such as `messages` or `1.0 / messages`. It is converted to `DOUBLE`, and a weight that is `NULL` or `NaN` is an error. Without it every edge weighs 1. A function that doesn't use weights has no argument `weight`.

### Conditions and properties of vertices {#conditions-and-properties-of-vertices}

Some functions need to know more about the vertices:

- `sources`, `source` and `target` pick vertices with a condition over their properties, such as `source := name = 'Ann'`. The condition must be `BOOLEAN`: a key alone, as in `source := 1`, is an error. A vertex for which the condition is `NULL` isn't picked.
- `community` and `embedding` are an expression over the properties of a vertex. By default they are the property of the same name, so the result of [`louvain`](./communities.md#louvain) can be passed on to [`modularity`](./communities.md#modularity) as in the example above.

### Names in arguments {#names-in-arguments}

In `weight` and in the arguments about vertices a name stands for a property of the elements that take part. `label.property` reads the property only from the elements with that label and is `NULL` for the others. A name that is no property refers to a table listed before in the `FROM` clause, or to a parameter of the function around the query:

<SqlLogicTest id="reference/sql/functions/graph/index/outer_names" />

These arguments can't contain subqueries, aggregates or window functions.

In the other arguments, such as `iterations`, a name always refers to such a table or parameter.

## Results {#results}

A function calculates its result for the whole graph, or for the part that `vertex_labels` and `edge_labels` choose, and the pattern reads it afterwards. A condition in the pattern filters the rows, not the graph.

- A property that the graph already has can't be given again. Choose another name with `result`:

<SqlLogicTest id="reference/sql/functions/graph/index/result" />

- `component` and `community` are numbers: the vertices with the same number belong together.
- Where several answers are equally good, the choice depends only on the graph: on the order of its element tables and of the keys in them. A function that draws random numbers takes a `seed`, and the same seed gives the same result.
- Sums of `DOUBLE` values can differ in the last digits from one run to the next.

## Limitations {#limitations}

- `WITH ORDINALITY` can't follow a graph function.
- A call in `GRAPH_TABLE` works on one property graph.
