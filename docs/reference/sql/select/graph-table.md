---
title: GRAPH_TABLE
description: "Match vertex and edge patterns against a property graph with GRAPH_TABLE, filter the matches, and return their properties as rows of a FROM item."
sidebar_position: 8
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`GRAPH_TABLE` is a `FROM` item that matches a path pattern against a [property graph](../statements/create-property-graph.md) and returns one row for every match. Its rows join, filter and aggregate like the rows of any table.

## Examples

The examples query this graph of people who follow each other:

```sql
CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, city TEXT);
CREATE TABLE follows (
    follower INTEGER REFERENCES people (id),
    followee INTEGER REFERENCES people (id),
    since DATE,
    PRIMARY KEY (follower, followee)
);
CREATE PROPERTY GRAPH social
    VERTEX TABLES (people)
    EDGE TABLES (
        follows
            SOURCE KEY (follower) REFERENCES people (id)
            DESTINATION KEY (followee) REFERENCES people (id)
    );
```

Whom does Ann follow, and since when:

<SqlLogicTest id="reference/sql/select/graph-table/example_001" />

Whom does Ann reach in two steps, other than herself:

<SqlLogicTest id="reference/sql/select/graph-table/example_002" />

A variable that appears twice stands for the same element, so this pattern finds pairs who follow each other:

<SqlLogicTest id="reference/sql/select/graph-table/example_003" />

An edge without an arrow matches in both directions:

<SqlLogicTest id="reference/sql/select/graph-table/example_004" />

The pattern can refer to tables listed before `GRAPH_TABLE` in the `FROM` clause:

<SqlLogicTest id="reference/sql/select/graph-table/example_005" />

A view can be defined over `GRAPH_TABLE`:

<SqlLogicTest id="reference/sql/select/graph-table/example_006" />

## Syntax

```sql
GRAPH_TABLE ( graph_name
    MATCH path_pattern [ WHERE condition ]
    COLUMNS ( expression [ AS column_name ] [, ...] )
) [ [ AS ] alias ]
```

A path pattern alternates vertex and edge patterns, and starts and ends with a vertex:

| Pattern | Matches |
|---|---|
| `( v IS label WHERE condition )` | a vertex |
| `-[ e IS label WHERE condition ]->` | an edge from the vertex on its left to the vertex on its right |
| `<-[ e IS label WHERE condition ]-` | an edge from the vertex on its right to the vertex on its left |
| `-[ e IS label WHERE condition ]-` | an edge in either direction |
| `->`, `<-`, `-` | an edge without a variable, label or condition |

Every part inside the brackets is optional. `IS a | b` matches elements that have label `a` or label `b`, and a colon works in place of `IS`: `(v:person)`. Without a label, a pattern matches every vertex, or every edge. Each label in the expression must be on at least one element of the pattern's kind.

`v.p` reads property `p` of the element bound to `v`. With a label expression, `p` must be a property of one of its labels. Without one, `p` must be a property somewhere in the graph. An element that has no property `p` gives `NULL`. Variables, labels and properties are found by the [rules for names in queries](../identifiers-and-keywords.md#columns-in-queries), and a parameter of a lambda hides a variable of the same name.

A `WHERE` inside an element pattern refers only to that element's own variable. The `WHERE` after the pattern refers to any of its variables. Both, and the `COLUMNS`, can refer to columns of tables listed earlier in the `FROM` clause.

A `COLUMNS` entry that is not a plain `v.p` needs `AS` to name its column. A plain `v.p` is named after the property.

## Privileges

A query with `GRAPH_TABLE` needs `SELECT` on the graph and `SELECT` on the columns of the element tables it reads: the columns behind the properties it uses, and the key columns that join its edges to their vertices. An element whose properties the query doesn't use needs `SELECT` on at least one column of its table. Reading the element tables doesn't require `USAGE` on their schemas.

The element tables are checked against the current user, also when `GRAPH_TABLE` is inside a view. The graph is checked like any table a view reads: against the view's owner, unless the view is `security_invoker`. A view over a graph therefore lets a role query the graph without `SELECT` on it, but not read element tables the role can't read itself.

## Limitations

- A `GRAPH_TABLE` takes one path pattern.
- Quantified paths such as `-[e]->{1,3}` and nested path patterns are not supported.
- `COLUMNS` can't contain aggregate, window or set-returning functions, and no part of `GRAPH_TABLE` can contain a subquery.
- Element patterns that share a variable must have the same label expression.
