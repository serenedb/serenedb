---
redirect_from:
    - /docs/sql/query_syntax/prepared_statements
title: "Prepared statements: PREPARE and EXECUTE"
sidebar_label: Prepared Statements
description: "Prepare a query once and run it with EXECUTE, passing parameters as ?, $1 or $name. See when it gets a fresh plan and list it in pg_prepared_statements."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB supports prepared statements where parameters are substituted when the query is executed.
This can improve readability and is useful for preventing [SQL injections](https://en.wikipedia.org/wiki/SQL_injection).

## Syntax

There are three syntaxes for denoting parameters in prepared statements: auto-incremented (`?`), positional (`$1`), and named (`$param`).

Not all clients support all of these syntaxes: the [JDBC client](../../integrations/drivers/java.md) only supports auto-incremented parameters in prepared statements.

### Example Dataset

In the following, we introduce the three different syntaxes and illustrate them with examples using the following table.

<SqlLogicTest id="reference/sql/prepared-statements/example_001" />


In our example query, we'll look for people whose name starts with a `B` and are at least 40 years old.
This will return a single row `<'Bob', 41>`.

### Auto-Incremented Parameters: `?`

SereneDB supports using prepared statements with auto-incremented indexing,
i.e., the position of the parameters in the query corresponds to their position in the execution statement.
For example:

<SqlLogicTest id="reference/sql/prepared-statements/example_002" />


Using the CLI client, the statement is executed as follows.

<SqlLogicTest id="reference/sql/prepared-statements/example_003" />


### Positional Parameters: `$1`

Prepared statements can use positional parameters, where parameters are denoted with an integer (`$1`, `$2`).
For example:

<SqlLogicTest id="reference/sql/prepared-statements/example_004" />


Using the CLI client, the statement is executed as follows.
Note that the first parameter corresponds to `$1`, the second to `$2`, and so on.

<SqlLogicTest id="reference/sql/prepared-statements/example_005" />


### Named Parameters: `$parameter`

SereneDB also supports named parameters where parameters are denoted with `$parameter_name`.
For example:

<SqlLogicTest id="reference/sql/prepared-statements/example_006" />


Using the CLI client, the statement is executed as follows.

<SqlLogicTest id="reference/sql/prepared-statements/example_007" />

The SQL text passed to `query()` can introduce parameters at execution time. If the supplied arguments leave a parameter’s type unresolved, execution fails with an error that names the parameters without a value: `Values were not provided for the following parameters: 1`.

### Declared Parameter Types

`PREPARE name(type, ...)` declares the types of the positional parameters `$1`, `$2`, and so on. `EXECUTE` converts each argument to the declared type and fails when an argument cannot be converted. A declared type keeps no modifier: `NUMERIC(5, 2)` declares `NUMERIC` and `TIMESTAMP(0)` declares `TIMESTAMP`, so the argument is not rounded to it. The row type of a table means the columns the table has when the statement runs: after `ALTER TABLE t ADD COLUMN`, a row for a parameter of type `t` needs the new column as well. Declared parameters count toward the arguments `EXECUTE` expects, even when the query does not use them, and `EXECUTE` with a different number of arguments fails. Parameters without a declared type get their type from the query, and `EXECUTE` converts text, numbers and times to it, so `1.4` becomes `1` for an `INTEGER` parameter. A `NUMERIC` parameter keeps all digits of its argument. With an argument that cannot be converted, the statement is planned for the argument's own type, and `EXECUTE` fails when that would change the types of the result columns.

<SqlLogicTest id="reference/sql/prepared-statements/example_011" />

A client can also declare parameter types when it prepares a statement over the PostgreSQL protocol, as most drivers do for their decimal and JSON values. A parameter declared `numeric` or `numeric[]` keeps the digits it is sent with: the statement rounds it only where it stores or casts it into a `DECIMAL(WIDTH, SCALE)`, and a comparison sees its exact value. Such a parameter holds up to 38 digits: digits after the decimal point past the 38th are rounded, and a value with more than 38 digits before the decimal point fails with SQLSTATE `22003`. `NaN` and the infinities are refused, as for [`DECIMAL`](./types/numeric.md#fixed-point-decimals). A parameter declared `jsonb` or `jsonb[]` is read as `JSON`.


## Plans

An execution of a prepared statement skips parsing, and it runs the plan the statement already has unless something below makes it plan the statement again first. [`pg_prepared_statements`](#listing-prepared-statements) counts which executions did.

- **Changed data.** A statement that reads tables and [inverted indexes](../../search/index.md) is planned again by its first execution after a table or index it reads has changed, and that execution's plan is kept in turn. Every committed write to a table is such a change, and in a transaction that has written to a table the statement reads, every execution plans it again. A statement that reads each of its tables only through an equality on a primary key, a unique key or a foreign key, such as `SELECT v FROM t WHERE id = $1` or `UPDATE t SET v = v + 1 WHERE id = $1`, keeps its plan across writes, and so does a statement that reads no table.
- **Changed storage layout.** A statement that sorts by a column and skips a constant `OFFSET`, whose plan leaves out the row groups the offset covers, is planned again by its first execution after the table's segments are flushed or compacted, by `VACUUM (FLUSH_TABLE)`, `VACUUM (COMPACT_TABLE)` or in the background, even when no row changed, and that execution's plan is kept in turn. Other statements keep their plans across flushes and compactions.
- **Schema and session changes.** A statement is planned again by its first execution after a change to something that it uses: a table, an index, a view, a function or a type, the owner of a view or a `SECURITY DEFINER` function, or what one of its names leads to, for example because a new table comes first on the `search_path`, or because the role now has a right to an object that the name passed over. The same happens after the session changes its `search_path`, its role or the current database, or a setting that took part in the plan, such as `TimeZone`, `integer_overflow`, `default_collation`, `default_null_order` or `default_order`. That execution's plan is kept in turn. Changes to other objects, in the same database or another one, leave the plan as it is. A statement prepared through the extended query protocol is planned again by the Bind or Describe before its next execution.
- **Values.** The values the index takes over are read at execution, so one plan serves them all: the query vector, a full-text query, the conditions the index answers, `LIMIT` and `OFFSET`. A parameter in a condition the index cannot answer, one that is itself an operand of `AND` or `OR`, and any parameter of a statement that calls `ts_dict_agg` or `ts_offsets` is planned with its value, on every execution.
- **Functions.** A statement that calls a function whose value holds for the whole query, such as `now()`, is planned on every execution. So is one that passes a parameter where a function needs the value before it sees the first row, such as the format in `strftime(ts, $1)` or the file in `read_parquet($1)`. The columns of `read_parquet($1)` depend on the file, so a driver that asks for the columns before it sends the values, such as asyncpg, can't read that statement. Write the file name into the statement there. Where only the type of a column depends on the value, as it does for the format in `strptime(s, $1)`, such a driver gets the column as text.
- **Files.** A statement whose planning looks at files is planned on every execution, so it always works with the files as they are then: one that takes its columns from a file, such as a `SELECT` from `read_csv`, `read_parquet` or `iceberg_scan`, or one that lists files with `glob`.

Drivers such as JDBC, Npgsql and psycopg send a query they run once together with its execution, without waiting for an answer in between. The files such a query reads are listed and opened once, as for a query sent as plain text. Only `COPY ... FROM $1` and a `PIVOT` over a file whose name is a parameter read that file twice. When another statement runs in between, or the client asks for an answer first with a Sync or Flush message, the execution lists and opens the files again and reads them as they are then.

An `EXECUTE` with a value that keeps its own type, such as an `INTEGER` for a `NUMERIC` parameter, plans the statement again for that execution. Declare the parameter's type or cast the value; client drivers that send typed parameters are not affected.

<SqlLogicTest id="reference/sql/prepared-statements/example_010" />


An execution planned with its values runs the plan the statement was prepared with instead when the values would change the types of the statement's result columns: `date_part($1, ts)` is `double precision` whatever part `$1` names, so a result column `date_part($1, ts) / 2` keeps its fraction. Where the values leave the result columns' types as they are, the execution computes in the types the values give: with `$1` set to `'hour'`, `date_part($1, ts) / 2 > 11` divides integers, in a condition and in a result column alike, where PostgreSQL divides `double precision` values. When a change to a table a statement reads changes the statement's result columns, for example a column added to the table of a `SELECT *`, `EXECUTE` fails with `cached plan must not change result type` (SQLSTATE `0A000`); prepare the statement again. A result column that holds a whole row, such as `SELECT t FROM t`, is no such change: it returns the row with the columns the table has now. A statement whose parameter types are only known from the arguments of each `EXECUTE` is not affected.

## Lifetime

A prepared statement belongs to the session that prepared it and lives until it is dropped or the session ends. `PREPARE` and `DEALLOCATE` take effect immediately: `ROLLBACK` does not undo them. A name can be prepared only once; preparing it again fails until the statement is dropped:

<SqlLogicTest id="reference/sql/prepared-statements/example_012" />


Names follow the rules for identifiers: an unquoted name is folded to lower case and a quoted name keeps its case, so `foo`, `FOO` and `"foo"` name one statement and `"Foo"` another.

Statements a client prepares through the extended query protocol share these names, exactly as the client sends them: `EXECUTE` runs them, `DEALLOCATE` drops them, and `PREPARE` cannot reuse their names. Only `COPY ... FROM STDIN`, `COPY ... TO STDOUT` and the empty query can't be run with `EXECUTE`, which fails with SQLSTATE `0A000`.

## Listing Prepared Statements

The `pg_catalog.pg_prepared_statements` view lists the prepared statements of the session: the name, the text that prepared it, when it was prepared, the parameter and result types, and `from_sql`, which is `true` for statements prepared with `PREPARE` and `false` for named statements prepared through the extended query protocol.

<SqlLogicTest id="reference/sql/prepared-statements/example_013" />

`generic_plans` counts the executions that ran the plan the statement already had, and `custom_plans` the executions that planned the statement first, for any of the reasons under [Plans](#plans). Each execution counts once: an `EXECUTE`, an `EXPLAIN EXECUTE`, and an execution of a statement prepared through the extended query protocol, where a Bind or Describe that plans the statement again makes its next execution count in `custom_plans`. `COPY ... FROM STDIN` and `COPY ... TO STDOUT` are planned on every execution, and the empty query never is. Below, the lookup by primary key keeps its plan across the `INSERT`, and the sum is planned again once:

<SqlLogicTest id="reference/sql/prepared-statements/plan_counts" />


## Dropping Prepared Statements: `DEALLOCATE`

To drop a prepared statement, use the `DEALLOCATE` statement:

<SqlLogicTest id="reference/sql/prepared-statements/example_008" />


Alternatively, use:

<SqlLogicTest id="reference/sql/prepared-statements/example_009" />


`DEALLOCATE ALL` drops every prepared statement of the session, including the named statements prepared through the extended query protocol. [`DISCARD ALL`](./statements/discard.md) drops them too.

<SqlLogicTest id="reference/sql/prepared-statements/example_014" />

