---
title: GRAPH_TABLE
description: "Match vertex and edge patterns against a property graph with GRAPH_TABLE, filter the matches, and return their properties as rows of a FROM item."
sidebar_position: 8
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`GRAPH_TABLE` is a `FROM` item that matches path patterns against a [property graph](../statements/create-property-graph.md) and returns one row for every match, or [one for every vertex or edge](#one-row-per-vertex-or-step) of its paths. Its rows join, filter and aggregate like the rows of any table.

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

Everyone Ann reaches in one to three steps, one row per path, so a person reached by two paths appears twice:

<SqlLogicTest id="reference/sql/select/graph-table/example_007" />

The shortest distance from Ann to everyone she reaches, herself included at distance zero:

<SqlLogicTest id="reference/sql/select/graph-table/example_008" />

Aggregates read the edges along a path:

<SqlLogicTest id="reference/sql/select/graph-table/example_009" />

`ACYCLIC` keeps the paths that visit no vertex twice:

<SqlLogicTest id="reference/sql/select/graph-table/example_010" />

A quantifier can repeat a parenthesized part of the path, and its `WHERE` tests every repetition:

<SqlLogicTest id="reference/sql/select/graph-table/example_011" />

Several path patterns are joined on the variables they share. Who follows the same person:

<SqlLogicTest id="reference/sql/select/graph-table/example_012" />

A path variable names the path, and functions read it. The people on the shortest path from Ann to Dee:

<SqlLogicTest id="reference/sql/select/graph-table/example_013" />

## Syntax

```sql
GRAPH_TABLE ( graph
    MATCH [ match_mode ] path_pattern [, ...] [ KEEP path_prefix ] [ WHERE condition ]
    [ rows_clause ]
    COLUMNS ( { expression [ AS column_name ] | [ variable. ]* } [, ...] )
) [ [ AS ] alias ]
```

where `graph` is the name of a property graph or a call of a [graph function](#graph-functions):

```sql
graph_name
graph_function ( graph [, argument ...] )
```

`path_pattern` is:

```sql
[ path_variable = ] [ path_prefix ] element_pattern [ ... ]
```

and `path_prefix` is:

```sql
[ path_search_prefix ] [ path_mode ] [ PATH | PATHS ]
```

and [`rows_clause`](#one-row-per-vertex-or-step) is one of:

```sql
ONE ROW PER MATCH
ONE ROW PER VERTEX ( vertex ) [ IN ( path_variable [, ...] ) ]
ONE ROW PER STEP ( vertex, edge, next_vertex ) [ IN ( path_variable [, ...] ) ]
```

A path pattern is a sequence of vertex and edge patterns:

| Pattern | Matches |
|---|---|
| `( v IS label WHERE condition )` | a vertex |
| `-[ e IS label WHERE condition ]->` | an edge from the vertex on its left to the vertex on its right |
| `<-[ e IS label WHERE condition ]-` | an edge from the vertex on its right to the vertex on its left |
| `-[ e IS label WHERE condition ]-` | an edge in either direction |
| `->`, `<-`, `-` | an edge without a variable, label or condition |

A vertex pattern can be left out at both ends of a path and between two edges, where any vertex matches: `->` is every edge, and `(a)-> ->(b)` two steps. Put a space between two arrows in a row. How many followers everyone has:

<SqlLogicTest id="reference/sql/select/graph-table/example_019" />

Vertex patterns next to each other match the same vertex, so `(v IS person)(w WHERE w.age > 30)` is one person over 30, bound to both variables.

Every part inside the brackets is optional. `IS` takes a [label expression](#label-expressions), and a colon works in its place: `(v:person)`. Without one, a pattern matches every vertex, or every edge.

`v.p` reads property `p` of the element bound to `v`. When the label expression names labels the element must have, `p` must be a property of one of them. Otherwise, as without `IS` or with `IS !archived`, `p` must be a property of some element the pattern can match. An element that has no property `p` gives `NULL`. Variables, labels and properties are found by the [rules for names in queries](../identifiers-and-keywords.md#columns-in-queries), and a parameter of a lambda hides a variable of the same name.

A `WHERE` inside an element pattern can refer to other elements too. The follows that came after the one before them:

<SqlLogicTest id="reference/sql/select/graph-table/example_020" />

Only [quantified parts and patterns with a path search prefix](#paths) limit which variables a `WHERE` inside them can use. The `WHERE` after the patterns refers to any variable. Every `WHERE`, and the `COLUMNS`, can also refer to columns of tables listed earlier in the `FROM` clause.

A `COLUMNS` entry that is not a plain `v.p` needs `AS` to name its column. A plain `v.p` is named after the property, and a plain call of an [element or path function](#element-and-path-functions), or of a function that [tells the rows apart](#one-row-per-vertex-or-step), after the function.

`v.*` stands for every property that `v.p` can read, in the order in which the graph lists its tables, their labels and their properties. A plain `*` stands for the properties of every element variable that no quantifier binds. [`EXCLUDE`, `REPLACE` and the other forms of the star](../expressions/star.md) work as in a `SELECT` list. A view keeps the columns that the star gave when the view was created. Everyone Ann follows, with all their properties but one:

<SqlLogicTest id="reference/sql/select/graph-table/example_025" />

Path patterns that share a variable match the same element there, and it satisfies the label expressions of all of them. Patterns that share none are combined in every possible way, like the tables of a cross join. Each pattern has its own path prefix, unless [`KEEP`](#one-prefix-for-several-patterns) gives them one, and the `WHERE` after the last pattern refers to the variables of all of them. A [match mode](#match-modes) decides whether they can use the same edge.

### Label expressions

| Expression | Elements it accepts |
|---|---|
| `a` | with label `a` |
| `a \| b` | with label `a`, label `b` or both |
| `a & b` | with both labels |
| `!a` | without label `a` |
| `%` | all, as every element has a label |

`!` binds tighter than `&`, and `&` tighter than `|`. Parentheses group: `(a | b) & !c`. Put a space or parentheses between `%` and an operator next to it, as in `a | %`. Each label must be on at least one element of the pattern's kind.

In this graph everyone is a `person`, and the two tables have a label of their own besides:

```sql
CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE contractors (id INTEGER PRIMARY KEY, name TEXT, agency TEXT);
CREATE TABLE offices (id INTEGER PRIMARY KEY, city TEXT);
CREATE PROPERTY GRAPH staff
    VERTEX TABLES (
        employees LABEL person PROPERTIES (name) LABEL employee NO PROPERTIES,
        contractors LABEL person PROPERTIES (name) LABEL contractor PROPERTIES (agency),
        offices LABEL office PROPERTIES (city)
    );
```

The people who aren't employees:

<SqlLogicTest id="reference/sql/select/graph-table/example_015" />

## Paths

A quantifier after an edge pattern repeats the edge, and a quantifier after a parenthesized part of the path repeats that part:

| Quantifier | Repetitions |
|---|---|
| `{n}` | exactly `n` |
| `{n,m}` | from `n` to `m` |
| `{n,}` | `n` or more |
| `{,m}` | from 0 to `m` |
| `*` | 0 or more |
| `+` | 1 or more |
| `?` | 0 or 1 |

`(a)-[e]->{1,3}(b)` matches paths of one, two or three edges from `a` to `b`. `(a) ((x)-[e]->(y) WHERE y.city = 'Berlin'){2} (b)` matches two steps that each end in Berlin. A parenthesized part without a quantifier only groups, and can have a `WHERE` too. With zero repetitions the vertices on both sides of the quantifier are the same vertex, so `(a)-[e]->{0,2}(b)` also matches every `a` as its own `b`, and `(a IS people)-[e]->?(b IS cities)` never does.

A variable inside a quantifier stands for a different element on every repetition. Outside its quantified part it can appear only inside an aggregate function, which reads all its repetitions: `count(e.*)` is the number of repetitions, and `sum(e.weight)`, `min(e.since)` or `count(DISTINCT e.label)` aggregate the property over them. Every aggregate function can be used, also with `FILTER`, `ORDER BY` or `WITHIN GROUP`. Without an `ORDER BY` it reads the repetitions in the order of the path. It can also refer to elements that have no quantifier. The variables of a `?` are the exception: they are read directly, and are `NULL` without a repetition.

The shortest way from Ann to everyone, and how many of the people on it live in her city:

<SqlLogicTest id="reference/sql/select/graph-table/example_022" />

A `WHERE` inside a quantified part tests every repetition. It can refer to the elements of that repetition and to elements outside that have no quantifier, and it can't contain an aggregate function. Whom does Bob reach through people who live outside his city:

<SqlLogicTest id="reference/sql/select/graph-table/example_021" />

Without a prefix a pattern returns every path, and each path is one row. A path may revisit vertices and edges, so the number of paths can grow very fast with the upper bound. A prefix selects among the paths that connect the same first and last vertex:

| Path search prefix | Paths per pair of first and last vertex |
|---|---|
| `ALL` | every path, the default |
| `ANY` | one |
| `ANY k` | up to `k` |
| `ANY SHORTEST` | one with the fewest edges |
| `ANY CHEAPEST` | one with the lowest [cost](#cheapest-paths) |
| `ALL SHORTEST` | every path with the fewest edges |
| `SHORTEST k` | up to `k`, fewest edges first |
| `SHORTEST [k] GROUP` | every path whose length is among the `k` smallest lengths, `k` being 1 when it is left out |

A path mode restricts the paths before any selection:

| Path mode | Paths |
|---|---|
| `WALK` | all, the default |
| `TRAIL` | that repeat no edge |
| `ACYCLIC` | that repeat no vertex |
| `SIMPLE` | that repeat no vertex, except that the last vertex may be the first |

The mode follows the prefix, before `GROUP`: `ANY SHORTEST TRAIL`, `SHORTEST 2 ACYCLIC GROUP`. The words `PATH` or `PATHS` after them, and `GROUPS` for `GROUP`, only make a query easier to read.

A quantifier without an upper bound (`*`, `+`, `{n,}`) needs a path search prefix, a path mode other than `WALK`, or the match mode `DIFFERENT EDGES`.

A `WHERE` inside the pattern restricts the paths that are searched: `ANY SHORTEST (a)-[e WHERE e.weight < 10]->*(b)` finds the shortest path among those that use only light edges, and `ANY SHORTEST ((a)-[e]->{1,10}(b) WHERE sum(e.weight) < 10)` the shortest among those whose weight is under 10. Such a `WHERE` can refer only to the variables of its own path pattern. The `WHERE` after the pattern filters the selected paths: `ANY SHORTEST (a)-[e]->*(b) WHERE sum(e.weight) < 10` returns the shortest path of each pair, and only where its weight is under 10.

A quantified part that a `WHERE` inside the pattern aggregates over needs an upper bound, a path mode other than `WALK`, or the match mode `DIFFERENT EDGES`. Every path through that part is checked, so such a query gets slower fast as the upper bound grows.

### Cheapest paths

`COST` at the end of an edge pattern, after its `WHERE`, gives every edge a cost, and `ANY CHEAPEST` finds the path whose edges cost the least in total. This graph has cities and the roads between them:

```sql
CREATE TABLE cities (name TEXT PRIMARY KEY);
CREATE TABLE roads (
    id INTEGER PRIMARY KEY,
    start_city TEXT REFERENCES cities (name),
    end_city TEXT REFERENCES cities (name),
    km INTEGER
);
CREATE PROPERTY GRAPH road_map
    VERTEX TABLES (cities)
    EDGE TABLES (
        roads
            SOURCE KEY (start_city) REFERENCES cities (name)
            DESTINATION KEY (end_city) REFERENCES cities (name)
    );
```

The shortest way by road from Berlin to every city, in kilometres:

<SqlLogicTest id="reference/sql/select/graph-table/example_014" />

`COST` takes any numeric expression over the edge's own variable and the columns of tables listed earlier in the `FROM` clause. The cost of an edge must be finite and neither negative nor `NULL`: a search that reaches an edge with another cost fails, unless a `WHERE` excludes the edge. An edge pattern without `COST` costs nothing, and a pattern with `ANY CHEAPEST` needs at least one with it.

### One prefix for several patterns

`KEEP` after the last path pattern gives all of them the same path prefix. The shortest way from Leipzig to Nuremberg that passes through Hamburg:

<SqlLogicTest id="reference/sql/select/graph-table/example_017" />

A pattern that has a path mode of its own follows both modes. `KEEP` can't be combined with a pattern that has a path search prefix of its own.

### Match modes

A match mode, written before the first path pattern, says whether an edge can appear in a match more than once:

| Match mode | Matches |
|---|---|
| `REPEATABLE ELEMENTS` | all, the default: path patterns can share edges, and so can the parts of one path |
| `DIFFERENT EDGES` | that use every edge once at most, over all path patterns together |

Vertices can repeat in both. A round trip between Berlin and Munich that takes no road twice:

<SqlLogicTest id="reference/sql/select/graph-table/example_018" />

With `DIFFERENT EDGES`, a path search prefix needs `MATCH` to have a single path pattern. `EDGE`, `EDGE BINDINGS`, `RELATIONSHIPS`, `RELATIONSHIP` and `RELATIONSHIP BINDINGS` mean the same as `EDGES`, and `ELEMENT` and `ELEMENT BINDINGS` the same as `ELEMENTS`.

## One row per vertex or step

A clause before `COLUMNS` splits every match into the vertices or the edges of its paths:

| Clause | Rows |
|---|---|
| `ONE ROW PER MATCH` | one per match, the default |
| `ONE ROW PER VERTEX (v)` | one per vertex of the path, bound to `v` |
| `ONE ROW PER STEP (v, e, w)` | one per edge of the path, bound to `e`, with the vertex before it bound to `v` and the one after it to `w` |

The roads of the shortest way from Berlin to Munich:

<SqlLogicTest id="reference/sql/select/graph-table/example_023" />

The variables of the clause are new ones, and only `COLUMNS` can use them. They read every property that some vertex table, or edge table, of the graph has, whatever labels the pattern names. `COLUMNS` can use the variables of the pattern too, with the same values on every row of a match. A path without edges has a single step, in which only the first vertex is bound and the other two variables are `NULL`.

With several path patterns, all their paths are split, and each pattern needs a path variable. `IN` picks the paths: `ONE ROW PER VERTEX (v) IN (p, q)`.

These functions tell the rows apart. They work only in `COLUMNS`, and all but `matchnum` need one of the last two clauses:

| Function | Returns |
|---|---|
| `matchnum()` | `bigint`: a number that all rows of a match share and no other match has |
| `path_name()` | `text`: the path variable of the path the row comes from, `NULL` for a pattern without one |
| `element_number(v)` | `bigint`: the position of the element in its path, where vertices are 1, 3, 5 and edges 2, 4, 6 |

Every way from Berlin to Munich that takes no road twice:

<SqlLogicTest id="reference/sql/select/graph-table/example_024" />

## Element predicates

| Predicate | True when |
|---|---|
| `v IS LABELED expression` | the element satisfies the [label expression](#label-expressions) |
| `v IS SOURCE OF e` | edge `e` starts at vertex `v` |
| `v IS DESTINATION OF e` | edge `e` ends at vertex `v` |
| `SAME(v, w, ...)` | all the variables are bound to the same element |
| `ALL_DIFFERENT(v, w, ...)` | no two of the variables are bound to the same element |
| `PROPERTY_EXISTS(v, p)` | the element has property `p`, whatever its value |

`IS NOT` negates the first three. The arguments are element variables and the name of a property, not expressions. The predicates work in `COLUMNS` and in every `WHERE`. They are `NULL` when a variable of a `?` has no element.

`IS SOURCE OF` tells the direction of an edge matched without an arrow. Who is connected to Bob, and does Bob follow them:

<SqlLogicTest id="reference/sql/select/graph-table/example_016" />

## Element and path functions

| Function | Returns |
|---|---|
| `element_id(v)` | `json`: the element table and the key of the vertex or edge bound to `v` |
| `path_length(p)` | `bigint`: the number of edges in the path |
| `path_cost(p)` | `double precision`: the total cost of a path found with `ANY CHEAPEST` |
| `vertices(p)` | `json[]`: the `element_id` of every vertex, in the order of the pattern |
| `edges(p)` | `json[]`: the `element_id` of every edge, in the order of the pattern |

`p` is a path variable, declared as in `MATCH p = (a)-[e]->(b)`. The functions work in `COLUMNS` and in the `WHERE` after the patterns, where they filter the selected paths. `element_id` also works inside an element pattern.

An `element_id` identifies the element within its graph, so two of them are equal exactly when they stand for the same vertex or edge.

## Graph functions

A [graph function](../functions/graph/index.md) runs an algorithm over the graph and gives what it finds to the vertices or the edges as a property, which the pattern reads like any other. [`pagerank`](../functions/graph/centrality.md#pagerank) gives every vertex a `rank`: the more edges lead to it from vertices of high rank, the higher. Whom does Bob follow, the highest rank first:

<SqlLogicTest id="reference/sql/select/graph-table/example_026" />

## Privileges

A query with `GRAPH_TABLE` needs `SELECT` on the graph and `SELECT` on the columns of the element tables it reads: the columns behind the properties it uses, and the key columns that join its edges to their vertices. An element whose properties the query doesn't use needs `SELECT` on at least one column of its table. A graph function needs it on the key columns of all vertices and edges that take part, and on the columns behind the properties in its arguments. Reading the element tables doesn't require `USAGE` on their schemas.

The element tables are checked against the current user, also when `GRAPH_TABLE` is inside a view. The graph is checked like any table a view reads: against the view's owner, unless the view is `security_invoker`. A view over a graph therefore lets a role query the graph without `SELECT` on it, but not read element tables the role can't read itself.

## Limitations

- Of the variables of a pattern with a path search prefix, other patterns can use only those of its first and last vertex.
- An edge variable that appears in several places must connect the same two vertex variables.
- A path variable can be used only in the functions above, and not inside a quantified part.
- A quantified part of a path can't contain another quantifier.
- A variable inside a quantified part can't appear in another element pattern.
- An aggregate function can refer to the variables of only one quantified part.
- Inside a lambda, an aggregate function over the variables of a quantified part can't have `DISTINCT`, `FILTER`, `ORDER BY` or a second argument that isn't a constant, and can't refer to other variables or to the parameters of the lambda.
- `COLUMNS` can contain aggregate functions only over the variables of quantified parts, and no window or set-returning functions. No part of `GRAPH_TABLE` can contain a subquery.
