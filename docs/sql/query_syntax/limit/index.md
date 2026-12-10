---
title: LIMIT / OFFSET
description: "Return the first rows of a result with LIMIT and skip rows with OFFSET. Take a percentage of rows, and add ORDER BY to get the same rows on every run."
sidebar_position: 8
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`LIMIT` is an output modifier. Logically it is applied at the very end of the query. The `LIMIT` clause restricts the amount of rows fetched. The `OFFSET` clause indicates at which position to start reading the values, i.e., the first `OFFSET` values are ignored.

Note that while `LIMIT` can be used without an `ORDER BY` clause, the results might not be deterministic without the `ORDER BY` clause. This can still be useful, however, for example when you want to inspect a quick snapshot of the data.

An `OFFSET` over rows whose order is not guaranteed, that is, a query without `ORDER BY` whose rows pass through an operation that does not [preserve their order](../../../compatibility/order_preservation.md), such as `GROUP BY` or a join, sends the client a `WARNING` notice: the rows it skips may differ between runs.

## Examples

Select the first 5 rows from the addresses table:

<SqlLogicTest id="sql/query_syntax/limit/index/example_001" />


Select the 5 rows from the addresses table, starting at position 5 (i.e., ignoring the first 5 rows):

<SqlLogicTest id="sql/query_syntax/limit/index/example_002" />


Select the top 5 cities with the highest population:

<SqlLogicTest id="sql/query_syntax/limit/index/example_003" />


Select 10% of the rows from the addresses table:

<SqlLogicTest id="sql/query_syntax/limit/index/example_004" />


## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

## Limitations

- In a correlated subquery, such as a `LATERAL` subquery, `LIMIT` and `OFFSET` take only literal values: a parameter, a subquery or a column of the outer query fails with `Non-constant limit not supported in correlated subquery` or `Correlated columns not supported in LIMIT/OFFSET`.
- On a `UNION`, `INTERSECT` or `EXCEPT`, `LIMIT` and `OFFSET` cannot be subqueries; a literal or a parameter works.
