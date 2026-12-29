---
title: CREATE PROPERTY GRAPH
description: "Define a property graph over tables and views with CREATE PROPERTY GRAPH, change its elements, labels and properties with ALTER PROPERTY GRAPH, and remove it with DROP PROPERTY GRAPH."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A property graph shows tables and views you already have as a graph: every row of a vertex table is a vertex, every row of an edge table is an edge that joins two vertices. The graph keeps no rows of its own, so it always reflects the current contents of its tables. Query it with [`GRAPH_TABLE`](../select/graph-table.md), and run algorithms over it with [graph functions](../functions/graph/index.md).

## Examples

Define a graph of people who follow each other. The edge table says which of its columns point at the source vertex and which at the destination vertex:

<SqlLogicTest id="reference/sql/statements/create-property-graph/example_001" />

Give the elements labels and properties. A property is a column or an expression over the columns of its element table. When an edge table has exactly one foreign key to each of its vertex tables, `SOURCE` and `DESTINATION` only need the vertex table:

<SqlLogicTest id="reference/sql/statements/create-property-graph/example_002" />

Add a label to an element, drop a property from a label, and add and drop an edge table:

<SqlLogicTest id="reference/sql/statements/create-property-graph/example_003" />

Rename a graph and drop it:

<SqlLogicTest id="reference/sql/statements/create-property-graph/example_005" />

## Syntax

```sql
CREATE [ TEMPORARY ] PROPERTY GRAPH graph_name
    [ { VERTEX | NODE } TABLES ( vertex_table [, ...] ) ]
    [ { EDGE | RELATIONSHIP } TABLES ( edge_table [, ...] ) ]
```

```sql
vertex_table:
    table_name [ AS alias ] [ KEY ( column [, ...] ) ] [ labels ]

edge_table:
    table_name [ AS alias ] [ KEY ( column [, ...] ) ]
        SOURCE { vertex_alias | KEY ( column [, ...] ) REFERENCES vertex_alias ( column [, ...] ) }
        DESTINATION { vertex_alias | KEY ( column [, ...] ) REFERENCES vertex_alias ( column [, ...] ) }
        [ labels ]

labels:
    properties
  | { LABEL label_name | DEFAULT LABEL } [ properties ] [ ... ]

properties:
    PROPERTIES ( expression [ AS property_name ] [, ...] )
  | PROPERTIES ALL COLUMNS
  | NO PROPERTIES
```

Each element is a table or view, named by its alias. It belongs to the database the graph is in or, named with its database (`other_db.public.people`), to another database of this server; a table of a [foreign server](./create-server.md) or of an external database attached with [`ATTACH`](./attach.md) can't be an element. Neither can a view that reads the graph itself, directly or through other views and functions: a statement that would make a graph read itself fails with `infinite recursion detected in rules for relation "..."`. The alias is the table name unless `AS` gives one, and no two elements of a graph share an alias, so the same table can appear twice under different aliases.

Each element needs a key that identifies its rows: the columns after `KEY`, or else the table's primary key. An edge connects to a source and a destination vertex. `SOURCE KEY (fk) REFERENCES v (pk)` matches the edge's `fk` columns to the vertex's `pk` columns, column by column, and the column types must be comparable. A bare vertex alias uses the foreign key between the two tables.

`REFERENCES` is a promise: every edge row's source and destination key matches exactly one row of the vertex table. Nothing checks it, unless a foreign key on the edge table does. A query that reads only the key of a vertex takes it from the edge and skips the vertex table, so an edge whose endpoint has no vertex row is still matched; a query that reads another property or filters the vertex leaves that edge out. An edge with a `NULL` endpoint key never matches.

An element without `LABEL` clauses has one label, named after its alias, carrying all its columns as properties. `DEFAULT LABEL` names that label explicitly, so it can be combined with others. `PROPERTIES ALL COLUMNS` makes every column of the table, as it is when the label is defined, a property of the same name. A property without `AS` must be a plain column, and takes the column's name.

The labels and properties of a graph follow these rules, checked on every `CREATE` and `ALTER`:

- A label on several elements has the same property names on each of them.
- A property name has one data type in the whole graph.
- Within one element, a property name has the same expression under every label.
- A property expression reads only the columns of its own element table. It can't contain subqueries, aggregate, window or set-returning functions, or a reference to the whole row.

A graph that uses what belongs to the session, such as a temporary table, function or type or a table of a [temporary database](./attach.md#attach-syntax), is temporary itself, and `CREATE PROPERTY GRAPH` says so with a notice. `ALTER PROPERTY GRAPH` fails when it would add one of them to a graph that isn't temporary. `COMMENT ON PROPERTY GRAPH` sets a comment on a graph.

## ALTER PROPERTY GRAPH

```sql
ALTER PROPERTY GRAPH graph_name ADD { VERTEX | NODE } TABLES ( vertex_table [, ...] ) [ ADD { EDGE | RELATIONSHIP } TABLES ( edge_table [, ...] ) ]
ALTER PROPERTY GRAPH graph_name ADD { EDGE | RELATIONSHIP } TABLES ( edge_table [, ...] )
ALTER PROPERTY GRAPH graph_name DROP { VERTEX | NODE | EDGE | RELATIONSHIP } TABLES ( alias [, ...] ) [ CASCADE | RESTRICT ]
ALTER PROPERTY GRAPH graph_name ALTER { VERTEX | NODE | EDGE | RELATIONSHIP } TABLE alias ADD LABEL label_name properties [ ADD LABEL ... ]
ALTER PROPERTY GRAPH graph_name ALTER { VERTEX | NODE | EDGE | RELATIONSHIP } TABLE alias DROP LABEL label_name [ CASCADE | RESTRICT ]
ALTER PROPERTY GRAPH graph_name ALTER { VERTEX | NODE | EDGE | RELATIONSHIP } TABLE alias ALTER LABEL label_name ADD PROPERTIES ( expression [ AS property_name ] [, ...] )
ALTER PROPERTY GRAPH graph_name ALTER { VERTEX | NODE | EDGE | RELATIONSHIP } TABLE alias ALTER LABEL label_name DROP PROPERTIES ( property_name [, ...] ) [ CASCADE | RESTRICT ]
ALTER PROPERTY GRAPH graph_name RENAME TO new_name
ALTER PROPERTY GRAPH graph_name SET SCHEMA schema_name
ALTER PROPERTY GRAPH graph_name OWNER TO role
```

Dropping a vertex table that edges connect to fails, unless `CASCADE` drops those edge tables too. An element keeps at least one label.

## DROP PROPERTY GRAPH

```sql
DROP PROPERTY GRAPH [ IF EXISTS ] graph_name [, ...] [ CASCADE | RESTRICT ]
```

`CASCADE` also drops the views that query the graph.

## Privileges

Creating a graph, or adding an element table to one, requires owning the element table. A property whose name is new to the graph requires `USAGE` on its data type. Altering or dropping a graph requires owning it.

The owner can query the graph, and `GRANT SELECT ON PROPERTY GRAPH graph_name TO role` lets another role query it. `SELECT` is the only privilege a graph has: `GRANT UPDATE ON PROPERTY GRAPH` is an error, and so is `GRANT ... ON TABLE` naming a graph. [`GRAPH_TABLE`](../select/graph-table.md#privileges) lists what a query needs. A role that neither owns a graph nor holds `SELECT` on it doesn't see it: the catalogs leave it out and naming it reports that it does not exist, as for a table ([What other roles can see](../../../operate/security/privileges.md#what-other-roles-can-see)).

## Dependencies

A graph depends on its element tables, on the columns it uses as keys and in properties, and on the functions and types its property expressions call. Dropping any of them fails while the graph uses it. With `CASCADE`, the drop removes only what uses it: the elements of a dropped table, or of the tables of a dropped database, the edges that end at them, or the properties that call a dropped function. A label on several elements loses such a property on each of them, since it has the same property names on all. The rest of the graph stays.

Renaming an element table, one of its columns, a function a property calls, or the graph itself carries the new name into the graph and into the views that query it, and so does moving any of them, or a type a property uses, to another schema. A column the graph uses can't change its type, and a function or macro that a property calls can't be replaced by one that would change the property's type or that its expression can't call.

A temporary graph doesn't stop other sessions from dropping the tables it uses. It goes on without the elements of a dropped table and the edges that end at them.

Views that query a graph depend on the labels and properties they use. An `ALTER PROPERTY GRAPH` that would leave one of them referring to a label or property its elements no longer have fails, and with `CASCADE` it drops them:

<SqlLogicTest id="reference/sql/statements/create-property-graph/example_004" />

`EXPORT DATABASE` and `COPY FROM DATABASE` include property graphs, after the tables and views they are built on.
