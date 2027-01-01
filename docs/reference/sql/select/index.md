---
redirect_from:
    - /docs/sql/query_syntax/filter
    - /docs/sql/query_syntax/groupby
    - /docs/sql/query_syntax/having
    - /docs/sql/query_syntax/limit
    - /docs/sql/query_syntax/orderby
    - /docs/sql/query_syntax/select
    - /docs/sql/query_syntax/values
    - /docs/sql/query_syntax/where
    - /docs/sql/statements/select
title: "SELECT: clauses, syntax and examples"
sidebar_label: SELECT
description: "Read rows with SELECT and shape them with WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, FILTER and VALUES, with the syntax and an example for each clause."
sidebar_position: 4
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './diagram.js';
import FilterRailroadSource from './filter.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

A `SELECT` statement reads rows from tables, views and other sources and returns them as a result table. Its clauses choose the columns, filter and group the rows, and sort and cut the result.

## Examples

Return every column and every row of `tbl`:

<SqlLogicTest id="reference/sql/select/index/example_001" />

Return one column of the rows that pass a condition:

<SqlLogicTest id="reference/sql/select/index/example_002" />

Sum `j` for each distinct value of `i`:

<SqlLogicTest id="reference/sql/select/index/example_003" />

Sort the rows by `i`, largest first, and keep three of them:

<SqlLogicTest id="reference/sql/select/index/example_004" />

Join two tables on the columns they share by name, listed in `USING`:

<SqlLogicTest id="reference/sql/select/index/example_005" />

Pick columns by their position in the table, counting from 1, with `#`:

<SqlLogicTest id="reference/sql/select/index/example_006" />

List each city of `addresses` once:

<SqlLogicTest id="reference/sql/select/index/example_007" />

Name the alias of a subquery in the select list to get each of its rows as one `STRUCT` value:

<SqlLogicTest id="reference/sql/select/index/example_008" />

The alias of a function in `FROM` that returns one value for each row, such as `json_array_elements` or `generate_series`, stands for that value:

<SqlLogicTest id="reference/sql/select/index/function_alias" />

## Syntax

The clauses of a `SELECT` statement are written in this order; the indented ones are needed less often:

<SqlLogicTest id="reference/sql/select/index/example_009" hideResult />

A [`WITH` clause](with.md) can come before the `SELECT` to define common table expressions.

Each clause below shows the part of the syntax diagram that covers it. The whole diagram is under [Full Syntax Diagram](#full-syntax-diagram).

## `SELECT` Clause

<RailroadDiagram source={RailroadSource} production="rrdiagram3" />

The `SELECT` clause lists what the query returns. It is written first, but its expressions are evaluated after the clauses that produce and filter the rows. It takes any expression, and also aggregates and window functions. `DISTINCT` drops repeated rows from the result.

### `SELECT` List

The select list is a list of [expressions](../expressions/index.md), one per result column. An expression can read any column of the sources in the `FROM` clause and combine them. A result is a table, so every column of it has a name: write `expr AS name` to set one, or SereneDB picks a name for the column.

Compute two columns from `col1` and `col2` and name them:

<SqlLogicTest id="reference/sql/select/index/select_002" />

The name can also come first, followed by a colon:

<SqlLogicTest id="reference/sql/select/index/select_003" />

Quote a column name with double quotes (`"`) when it holds spaces or other special characters:

<SqlLogicTest id="reference/sql/select/index/select_010" />

<DocCallout type="tip">
A query finds a column such as the `UserId` of a file in any case, with and without quotes, when no column has the exact name. See [Names in queries](../identifiers-and-keywords.md#columns-in-queries) for more details.
</DocCallout>

### Star Expressions

`*` in the select list stands for every column of the `FROM` clause:

<SqlLogicTest id="reference/sql/select/index/select_011" />

A [star expression](../expressions/star.md) turns into several columns, chosen from what the `FROM` clause provides. Besides `*` for all of them, columns can be picked by a regular expression or by a lambda function. The [star expression page](../expressions/star.md) covers every form.

Leave out the `city` column:

<SqlLogicTest id="reference/sql/select/index/select_006" />

Return every column, with `lower(city)` in place of `city`:

<SqlLogicTest id="reference/sql/select/index/select_007" />

Return the columns whose names match a regular expression:

<SqlLogicTest id="reference/sql/select/index/select_012" />

Apply a function to each column of the table:

<SqlLogicTest id="reference/sql/select/index/select_009" />

### `DISTINCT` Clause

`SELECT DISTINCT` keeps one copy of each row and drops the repeats:

<SqlLogicTest id="reference/sql/select/index/select_013" />

<DocCallout type="tip">
Removing repeated rows is costly, so add `DISTINCT` only to queries that need it.
</DocCallout>

### `DISTINCT ON` Clause

`DISTINCT ON (expressions)` returns a single row for each distinct value of the listed expressions. With an `ORDER BY`, that row is the first one of its group in the sort order. Without `ORDER BY`, any row of the group can come back.

Keep the most populous city of each country:

<SqlLogicTest id="reference/sql/select/index/select_014" />

<DocCallout type="tip">
On a large table, `DISTINCT` over every column is costly. `DISTINCT ON` over a few columns whose values are unique enough is cheaper; the key columns of a table make every row unique.
</DocCallout>

### Aggregates

An [aggregate function](../functions/aggregates.md) folds many rows into one value. A select list with an aggregate makes the query an aggregate query, where every expression must sit inside an aggregate or be one of the groups the [`GROUP BY` clause](#group-by-and-having-clauses) lists.

Count the rows of `addresses`:

<SqlLogicTest id="reference/sql/select/index/select_015" />

Count them per city:

<SqlLogicTest id="reference/sql/select/index/select_016" />

<a id="aggregate-function-syntax-including-filter-clause"></a>

### `FILTER` Clause

An aggregate call can end with `FILTER (WHERE condition)`, and then only the rows that meet the condition reach that aggregate. It works as a `WHERE` that applies to one aggregate, so one query can compute aggregates over different subsets of its rows. The `WHERE` keyword inside the parentheses is optional.

<RailroadDiagram source={FilterRailroadSource} production="rrdiagram" />

Count all rows, the rows with `i <= 5` and the rows with an odd `i`:

<SqlLogicTest id="reference/sql/select/index/filter_001" />

<DocCallout type="tip">
To count the rows that meet a condition, `sum` over a boolean does the same without `FILTER`: `sum(i <= 5)`.
</DocCallout>

Each aggregate can take its own function and its own condition, and a condition can combine several tests:

<SqlLogicTest id="reference/sql/select/index/filter_002" />

`FILTER` also turns rows into columns, one aggregate per column. The columns are fixed when the query is written; to pivot on values known only at run time, a program can build the query text and send it, and SereneDB runs it on data larger than memory.

Build a table where each row has a year, or `NULL` for some of them:

<SqlLogicTest id="reference/sql/select/index/filter_003" />

Count the rows of each year in a column of its own:

<SqlLogicTest id="reference/sql/select/index/filter_004" />

A `CASE` expression inside the aggregate returns the same counts, since `count` skips `NULL` values:

<SqlLogicTest id="reference/sql/select/index/filter_005" />

The `CASE` form breaks with aggregates that keep `NULL` values. `first` and `last` take whatever value comes first or last, `NULL` included, which makes them a good fit for moving values into columns without combining them. With `FILTER`, `first` takes the first row of each year:

<SqlLogicTest id="reference/sql/select/index/filter_006" />

With `CASE`, the rows of the other years reach `first` as `NULL`, and a column is `NULL` whenever such a row comes first:

<SqlLogicTest id="reference/sql/select/index/filter_007" />

`list` and `array_agg` behave the same way: with `CASE`, the list holds a `NULL` for every row that fails the condition, and with `FILTER` those rows are left out.

[Count and sum rows by condition](../expressions/conditional.md#count-and-sum-rows-by-condition) shows the `CASE` form on its own.

### Window Functions

A [window function](../functions/window.md) computes a value for each row from other rows of the result. The `OVER` clause marks it and holds the window specification, which sets the rows the function sees for each row. The [window functions page](../functions/window.md) has the details.

Number the rows:

<SqlLogicTest id="reference/sql/select/index/select_017" />

Subtract the previous `amount`, in order of `time`, from each `amount`:

<SqlLogicTest id="reference/sql/select/index/select_018" />

### `unnest` Function

The [`unnest`](unnest.md) function removes one level of nesting from an [array](../types/arrays-and-lists.md), a [list](../types/arrays-and-lists.md) or a [struct](../types/struct-and-row.md). An `INTEGER[]` value gives one `INTEGER` row per element, and a `STRUCT(a INTEGER, b INTEGER)` value gives the two columns `a INTEGER` and `b INTEGER`. The values that come out are plain scalars, which are easier to work with.

Turn an array into rows:

<SqlLogicTest id="reference/sql/select/index/select_019" />

Turn a struct into columns:

<SqlLogicTest id="reference/sql/select/index/select_020" />

### Row IDs

Every table has a [`rowid` pseudocolumn](https://docs.oracle.com/cd/B19306_01/server.102/b14200/pseudocolumns008.htm), which returns an identifier of each row derived from where the row is stored.

<SqlLogicTest id="reference/sql/select/index/example_010" />

The rows of one storage segment get consecutive identifiers (0, 1, ...) as long as none of them were deleted. Deletions introduce gaps in the rowids:

<SqlLogicTest id="reference/sql/select/index/example_011" />

On a table of a SereneDB database, the `rowid` is the row's position in the snapshot the statement reads. On a table that keeps its [insertion order](../../postgresql-compatibility/behavior-differences.md#insertion-order), it counts the rows in that order. On any other table, the upper 32 bits number the storage segment that holds the row and the lower 32 bits the row within it. Every row has a distinct `rowid` within a snapshot, but a later snapshot can give the same value to another row: an `UPDATE` moves the rows it changes, and a commit, a [compaction](../../../search/visibility-and-maintenance.md#background-compaction) or an index build can renumber the others. A `rowid` is therefore valid only within the statement that read it, and across statements only in a `REPEATABLE READ` transaction, until that transaction writes to the table: the rows it has written itself move when it writes more. A `rowid` carried from an earlier snapshot, or from before such a write, can update or delete a different row.

<DocCallout type="bestPractice">
Don't use `rowid` values as identifiers of rows.
</DocCallout>

<DocCallout type="note">

A column of the table named `rowid` hides the `rowid` pseudocolumn.

</DocCallout>

## `FROM` Clause

<RailroadDiagram source={RailroadSource} production="rrdiagram4" />

The [`FROM` clause](joins.md) names the data the rest of the query works on, and the query starts there. It can hold one table, several tables joined together, or a subquery.

## `SAMPLE` Clause

<RailroadDiagram source={RailroadSource} production="rrdiagram10" />

The [`SAMPLE` clause](./sampling.md) runs the query on a sample of the rows of the source. A query over a sample can run much faster, and its result is less accurate. A sample is also a quick way to look at a dataset while exploring it. The sample is drawn from the output of the `FROM` clause, after its joins and before `WHERE` and any aggregate. The [Samples](./sampling.md) page covers the methods.

## `WHERE` Clause

<RailroadDiagram source={RailroadSource} production="rrdiagram5" />

The `WHERE` clause keeps only the rows that meet its condition, so the query works on the subset of the data you need. It applies right after the `FROM` clause.

Keep the row whose `id` is 3:

<SqlLogicTest id="reference/sql/select/index/where_001" />

Keep the rows that match a `LIKE` pattern, which compares case-sensitively:

<SqlLogicTest id="reference/sql/select/index/where_002" />

Keep the rows that match an `ILIKE` pattern, which ignores case:

<SqlLogicTest id="reference/sql/select/index/where_003" />

Combine two conditions with `OR`:

<SqlLogicTest id="reference/sql/select/index/where_004" />

To find the rows where a column has no value, use `IS NULL`: `= NULL` finds no rows, as [NULL values](../types/nulls.md#compare-with-null) explains.

## `GROUP BY` and `HAVING` Clauses

<RailroadDiagram source={RailroadSource} production="rrdiagram6" />

The `GROUP BY` clause lists the columns that form the groups for the aggregates of the select list. A query with `GROUP BY` is an aggregate query, whether or not its select list calls an aggregate.

`GROUP BY` puts all rows with the same values in the grouping columns into one group and returns one row per group. The grouping columns keep their values, and every other column has to pass through an [aggregate function](../functions/aggregates.md) such as `count`, `sum` or `avg`.

Count the rows of each city in `addresses`:

<SqlLogicTest id="reference/sql/select/index/groupby_001" />

Average the income of each street in each city:

<SqlLogicTest id="reference/sql/select/index/groupby_002" />

<a id="exploiting-functional-dependencies-for-group-by"></a>

### `GROUP BY` and Primary Keys

The primary key of a table picks one of its rows, so a query grouped by it can read every other column of that table without an aggregate:

<SqlLogicTest id="reference/sql/select/index/groupby_primary_key" />

This needs all columns of the primary key in the `GROUP BY` clause, or in every one of its [grouping sets](grouping-sets.md), and the table itself in the `FROM` clause: a unique constraint, a view or a subquery doesn't count. A view or function with such a query depends on the primary key, which can't be dropped before it.

<a id="group-by-all-examples"></a>

### `GROUP BY ALL`

`GROUP BY ALL` groups by every column of the select list that is not inside an aggregate function. The columns are then written in one place only, and the groups always match the columns the query returns, so rows can't get repeated by a missing group column. See also [SQL Extensions](../../postgresql-compatibility/serenedb-extensions.md).

Group by `city` and `street_name`, which returns each pair once:

<SqlLogicTest id="reference/sql/select/index/groupby_003" />

Average the income of each street in each city. `income` is inside `avg`, so it is not a group:

<SqlLogicTest id="reference/sql/select/index/groupby_004" />

### Multiple Dimensions

A plain `GROUP BY` groups along one set of columns. [`GROUPING SETS`, `CUBE` and `ROLLUP`](grouping-sets.md) group along several sets in one query; the [`GROUPING SETS`](grouping-sets.md) page describes them.

### `HAVING`

`HAVING` filters the groups once `GROUP BY` has formed them. It is written like a `WHERE` clause; the difference is the timing, as `WHERE` filters rows before they are grouped and `HAVING` filters the groups.

Count the rows of each city and keep the cities with 50 rows or more:

<SqlLogicTest id="reference/sql/select/index/having_001" />

Keep the streets whose average income is more than twice their median income:

<SqlLogicTest id="reference/sql/select/index/having_002" />

## `WINDOW` Clause

<RailroadDiagram source={RailroadSource} production="rrdiagram7" />

The [`WINDOW` clause](./window-and-qualify.md) gives names to windows that window functions then refer to. A query with several window functions over the same window writes the window once this way.

## `QUALIFY` Clause

<RailroadDiagram source={RailroadSource} production="rrdiagram11" />

The [`QUALIFY` clause](./window-and-qualify.md) filters rows by the results of [window functions](../functions/window.md).

## `ORDER BY`, `LIMIT` and `OFFSET` Clauses

<RailroadDiagram source={RailroadSource} production="rrdiagram8" />

`ORDER BY`, `LIMIT` and `OFFSET` shape the output and apply at the end of the query. `ORDER BY` sorts the rows, ascending or descending. `LIMIT` caps the number of rows returned, and `OFFSET` skips rows at the start.

### `ORDER BY`

`ORDER BY` applies just before `LIMIT` and `OFFSET`, if the query has them. It sorts the rows by its expressions, each in ascending or descending order, and each expression can also say whether `NULL` values go first or last.

`ORDER BY` takes one or more expressions, separated by commas. An `ORDER BY` with no expression is a syntax error; leave the clause out instead. Each item is a scalar expression, such as a column name, a column position counted from 1, or the keyword `ALL`. An item can be followed by a direction, `ASC` or `DESC` (`ASC` by default), and by `NULLS FIRST` or `NULLS LAST` (`NULLS LAST` by default). `USING <` and `USING >` are PostgreSQL's other spelling of `ASC` and `DESC`.

The examples below use this table:

<SqlLogicTest id="reference/sql/select/index/orderby_003" />

Sort the planets by their number of moons, with the default direction and `NULL` order:

<SqlLogicTest id="reference/sql/select/index/orderby_004" />

Sort them by their number of moons, largest first, with `NULL` values last:

<SqlLogicTest id="reference/sql/select/index/orderby_005" />

Rows that are equal on every `ORDER BY` expression come back in any order, such as the two terrestrial planets when sorting by `kind` alone. Sort by `kind` and then by `planet`, both with the default order, to fix the order of every row:

<SqlLogicTest id="reference/sql/select/index/orderby_006" />

<a id="order-by-all-examples"></a>

### `ORDER BY ALL`

`ORDER BY ALL` sorts by every column of the result, from the left to the right. `ORDER BY ALL ASC` or `ORDER BY ALL DESC` sets the direction, and `NULLS FIRST` or `NULLS LAST` the place of `NULL` values. `ALL` must be the only item of the `ORDER BY` clause: next to another expression it is a syntax error.

Sort by `planet`, then `kind`, then `moons`, ascending:

<SqlLogicTest id="reference/sql/select/index/orderby_008" />

The same, descending:

<SqlLogicTest id="reference/sql/select/index/orderby_009" />

### `NULL` Order Modifier

By default, SereneDB sorts in ascending order (`ASC`) and puts `NULL` values last (`NULLS LAST`). `DESC` also puts them last. A query written for a PostgreSQL server expects `NULL` values first in `DESC` order: add `NULLS FIRST` or `NULLS LAST` to it, or set `default_null_order` to `NULLS_LAST_ON_ASC_FIRST_ON_DESC`. Two settings change the defaults.

`default_null_order` sets where `NULL` values go when an `ORDER BY` item doesn't say: `NULLS_FIRST`, `NULLS_LAST`, `NULLS_FIRST_ON_ASC_LAST_ON_DESC` or `NULLS_LAST_ON_ASC_FIRST_ON_DESC`:

<SqlLogicTest id="reference/sql/select/index/orderby_001" />

`default_order` sets the direction of an `ORDER BY` item that doesn't give one, `ASC` or `DESC`:

<SqlLogicTest id="reference/sql/select/index/orderby_002" />

### Collations

By default, text sorts by its binary UTF-8 bytes. That order suits ASCII text such as English, and puts the letters of other languages in the wrong place. Collations fix this; see the [Collations page](../expressions/collations.md).

Region- and language-specific collations, such as German, are available, so a query can sort by one of them. German sorts `ä` next to `a`, while the binary order puts it after `z`:

<SqlLogicTest id="reference/sql/select/index/orderby_007" />

### `LIMIT` and `OFFSET`

`LIMIT` sets the most rows the query returns, and `OFFSET` the number of rows to skip before the first one returned. Both apply last, after the rows are sorted.

Without `ORDER BY`, the rows that `LIMIT` keeps can differ from one run to the next. That is still handy for a quick look at some of the data. With the `preserve_insertion_order` setting on, a query that only filters a table keeps the same first rows in every run; see [Row order without ORDER BY](../../postgresql-compatibility/behavior-differences.md#row-order-without-order-by).

A query without `ORDER BY` whose rows come in no guaranteed [order](../../postgresql-compatibility/behavior-differences.md), such as one that has a `GROUP BY` or a join, or that reads a table while `preserve_insertion_order` is off, sends the client a `WARNING` notice when it has an `OFFSET`: the rows it skips may differ between runs.

Return the first five rows of `addresses`:

<SqlLogicTest id="reference/sql/select/index/limit_001" />

Skip five rows and return up to five of the rest:

<SqlLogicTest id="reference/sql/select/index/limit_002" />

Return the five cities with the most rows:

<SqlLogicTest id="reference/sql/select/index/limit_003" />

Return 10% of the rows:

<SqlLogicTest id="reference/sql/select/index/limit_004" />

### Limitations

- In a correlated subquery, such as a `LATERAL` subquery, `LIMIT` and `OFFSET` take only literal values: a parameter, a subquery or a column of the outer query fails with `Non-constant limit not supported in correlated subquery` or `Correlated columns not supported in LIMIT/OFFSET`.
- On a `UNION`, `INTERSECT` or `EXCEPT`, `LIMIT` and `OFFSET` cannot be subqueries; a literal or a parameter works.

## `VALUES` List

<RailroadDiagram source={RailroadSource} production="rrdiagram9" />

A `VALUES` list writes rows out in the query text, in place of a `SELECT`. It can be a statement of its own, a table in the `FROM` clause, or the rows of an `INSERT INTO`.

Return two rows:

<SqlLogicTest id="reference/sql/select/index/values_001" />

Use two rows as a table in `FROM` and name its columns:

<SqlLogicTest id="reference/sql/select/index/values_002" />

Insert two rows into a table:

<SqlLogicTest id="reference/sql/select/index/values_003" />

Create a table from a `VALUES` list:

<SqlLogicTest id="reference/sql/select/index/values_004" />

## Common Table Expressions

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

[`WITH`](with.md) describes common table expressions.

## Full Syntax Diagram

The whole `SELECT` statement:

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
