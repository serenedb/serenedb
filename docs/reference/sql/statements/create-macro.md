---
redirect_from:
    - /docs/sql/statements/create_macro
title: CREATE MACRO
description: "Define scalar and table macros with CREATE MACRO, and SQL functions with CREATE FUNCTION and LANGUAGE sql, overloaded by parameter count or types."
split: headings
sidebar_position: 13
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-macro.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The `CREATE MACRO` statement can create a scalar or table macro (function) in the catalog.

For a scalar macro, `CREATE MACRO` is followed by the name of the macro, and optionally parameters within a set of parentheses. The keyword `AS` is next, followed by the text of the macro. By design, a scalar macro may only return a single value. For a table macro, the syntax is similar to a scalar macro except `AS` is replaced with `AS TABLE`. A table macro may return a table of arbitrary size and shape.

<DocCallout type="tip">
If a `MACRO` is temporary, it is only usable within the same database connection and is deleted when the connection is closed. Call it as `pg_temp.name(...)`: without the schema, it is used only when no other function of that name takes the call.
</DocCallout>

## Examples

### Scalar Macros

Create a macro that adds two expressions (`a` and `b`):

<SqlLogicTest id="reference/sql/statements/create-macro/example_001" />

Create a macro, replacing possible existing definitions:

<SqlLogicTest id="reference/sql/statements/create-macro/example_002" />

Create a macro if it does not already exist, else do nothing:

<SqlLogicTest id="reference/sql/statements/create-macro/example_003" />

Create a macro for a `CASE` expression:

<SqlLogicTest id="reference/sql/statements/create-macro/example_004" />

Create a macro that does a subquery:

<SqlLogicTest id="reference/sql/statements/create-macro/example_005" />

Macros are schema-dependent, and have an alias, `FUNCTION`:

<SqlLogicTest id="reference/sql/statements/create-macro/example_006" />

Create a macro with a default parameter:

<SqlLogicTest id="reference/sql/statements/create-macro/example_007" />

Create a macro `arr_append` (with a functionality equivalent to `array_append`):

<SqlLogicTest id="reference/sql/statements/create-macro/example_008" />

Create a macro with a typed parameter:

<SqlLogicTest id="reference/sql/statements/create-macro/example_009" />

Declare the type of the result with `RETURNS`. The value of the expression is cast to it:

<SqlLogicTest id="reference/sql/statements/create-macro/example_050" />

### Table Macros

Create a table macro without parameters:

<SqlLogicTest id="reference/sql/statements/create-macro/example_010" />

Create a table macro with parameters (that can be of any type):

<SqlLogicTest id="reference/sql/statements/create-macro/example_011" />

Create a table macro that returns multiple rows. It will be replaced if it already exists, and it is temporary (will be automatically deleted when the connection ends):

<SqlLogicTest id="reference/sql/statements/create-macro/example_012" />

Pass an argument as a list:

<SqlLogicTest id="reference/sql/statements/create-macro/example_013" />

An example for how to use the `get_users` table macro is the following:

<SqlLogicTest id="reference/sql/statements/create-macro/example_014" />

To define macros on arbitrary tables, use the [`query_table` function](../functions/utility.md). For example, the following macro computes a column-wise checksum on a table:

<SqlLogicTest id="reference/sql/statements/create-macro/example_015" />

An argument that is a constant expression takes the place of its parameter as its value, so it can stand where a constant is required, such as in `LIMIT`. Any other argument that the query reads more than once, other than a column or a parameter, is evaluated once for each call.

### SQL Functions

`CREATE FUNCTION` also takes PostgreSQL's form of an SQL function: typed parameters, a `RETURNS` clause, `LANGUAGE sql` and the body as a string. In place of the string, the body can be an expression, as in `RETURN a + 1`, or one query, as in `BEGIN ATOMIC SELECT a + 1; END`. Any language other than `sql` is not supported. The function returns its `RETURNS` type, reached from the body's type the way PostgreSQL assigns a value to a column of that type. As in PostgreSQL, a type modifier of the result, such as the precision and scale of `numeric(4,2)`, is not applied:

<SqlLogicTest id="reference/sql/statements/create-macro/example_036" />

A parameter can also be a type alone. The body reads every parameter by its place, as `$1`, `$2` and so on, with or without a name:

<SqlLogicTest id="reference/sql/statements/create-macro/unnamed_parameters" />

In the body, a parameter is a value of the call: it can stand next to an aggregate, in a `HAVING` clause, in a `WITH` query or in a nested subquery, and an aggregate over a parameter aggregates the rows of the query it is written in, never those of the query that calls the function. So a function is not an aggregate or a window function itself, and `OVER`, `DISTINCT`, `FILTER` and `ORDER BY` in its call are errors:

<SqlLogicTest id="reference/sql/statements/create-macro/example_040" />

A name in the body means a column first, one of the query it stands in or of a query around it, and then a parameter. To read a parameter that has the name of a column, write the name of the function before it, as `function_name.parameter`. This works everywhere in the body. When a column `UserId` stands next to a parameter `userid`, the name `userid` is [an error](../identifiers-and-keywords.md#columns-in-queries), since it can mean both. A parameter of a composite type gives its fields as `parameter.field`:

<SqlLogicTest id="reference/sql/statements/create-macro/example_044" />

`STRICT`, or `RETURNS NULL ON NULL INPUT`, makes the function return `NULL` without running its body when any argument is `NULL`, and a set-returning function return no rows. `CALLED ON NULL INPUT`, the default, runs the body:

<SqlLogicTest id="reference/sql/statements/create-macro/example_045" />

A parameter takes a default after `DEFAULT` or `=`, as well as after `:=`. Each call that leaves the argument out computes the default, with the privileges of its caller. A default can call functions, but cannot use columns, other parameters or subqueries:

<SqlLogicTest id="reference/sql/statements/create-macro/parameter_default" />

`IMMUTABLE`, `STABLE` and `VOLATILE`, volatile by default, are shown in `pg_proc.provolatile` and in the function's definition; what a call evaluates follows its body. `pg_proc.prosrc` shows the text of a macro, and a body given as a string, as it was written.

A function runs with the privileges of the role that calls it, also when a view calls it: the tables its body reads and the functions it calls are checked for that role, and `current_user` returns it. `SECURITY DEFINER` runs the body with the privileges of the function's owner instead, and `current_user` in the body returns the owner, while the arguments are still evaluated with the caller's privileges. The names the body looks up while it runs, such as `'myschema.t'::regclass`, `to_regclass('myschema.t')` or the object of `has_table_privilege('myschema.t', 'SELECT')`, are looked up as the owner too. The body of a `SECURITY DEFINER` function cannot change the session's role: `set_config('role', ...)` and `set_config('session_authorization', ...)` there fail with `cannot set parameter "role" within security-definer function`. `SECURITY INVOKER` is the default, and `pg_proc.prosecdef` shows which one a function uses. `SECURITY DEFINER` does not make a call slower: either way the body is optimized together with the query that calls it. Creating a function checks no privileges on the tables its body reads or writes and the functions it calls: the role the body runs as needs them when it runs. Every role may use the function's language, `sql`: the built-in languages take no [`GRANT` or `REVOKE`](../../../operate/security/privileges.md#available-privileges).

A body given as a string resolves the names it does not qualify through the `search_path` of the session that calls it, in each call, and so does the [text of a macro](#text-of-a-macro). A body with `RETURN` or `BEGIN ATOMIC` looks its names up once, when it is created: it keeps the tables, functions and types that it found, whichever session calls it, and follows them when they are renamed or moved. `SET search_path = schema, ...` (or `TO`) gives the function a path of its own, which the body uses instead, also when the function is created and when a view calls it; `SET search_path FROM CURRENT` takes the creating session's path. In the body, `current_setting('search_path')`, `current_schema()` and `current_schemas()` report the function's path, and the last two list only the schemas the role the body runs as may use: the function's owner for a `SECURITY DEFINER` function. A `SECURITY DEFINER` function should set one, so that a caller cannot put objects of its own in the way of the names the body uses. `pg_proc.proconfig` shows the setting and `pg_get_functiondef` prints it. A function can set only `search_path`: `SET` of any other parameter fails with `SET of parameter "..." on a function is not supported`.

A function that `RETURNS void` runs its body to the end, every row of a query body included, and returns `NULL`. A function whose body modifies data cannot be called for each row of a query:

<SqlLogicTest id="reference/sql/statements/create-macro/example_047" />

Without `SETOF`, the function returns the first row of the body, also when its result calls a set-returning function such as `unnest`, and `NULL` when the body returns no rows. `RETURNS SETOF <type>` returns every row of the body. Called in `FROM`, the function's column is named after the function:

<SqlLogicTest id="reference/sql/statements/create-macro/example_037" />

A function can return a composite type, such as the rows of a table. Its body returns one value of that type or one column for each field:

<SqlLogicTest id="reference/sql/statements/create-macro/example_051" />

`RETURNS TABLE` names and types the columns:

<SqlLogicTest id="reference/sql/statements/create-macro/example_038" />

In `FROM`, the function's name stands for its rows, as a table's name does, until an alias takes its place:

<SqlLogicTest id="reference/sql/statements/create-macro/example_052" />

An `OUT` parameter is a column of the result and an `INOUT` parameter is both an argument and a column. A function with one output returns that type, one with several returns a record of them, and `RETURNS SETOF` with outputs returns every row. A `RETURNS` clause next to outputs must name that type: the output's type for one output, `record` for several. Called in `FROM`, a record function returns its outputs as columns:

<SqlLogicTest id="reference/sql/statements/create-macro/example_039" />

### Moving to Another Schema

`ALTER FUNCTION`, `ALTER PROCEDURE`, `ALTER ROUTINE` or `ALTER MACRO ... SET SCHEMA` moves a function, procedure or macro, scalar or table, to another schema:

<SqlLogicTest id="reference/sql/statements/create-macro/example_048" />

An argument list after the name moves that overload alone, and the function's only overload when the list is left out; with several overloads and no list, the statement fails with `function name "..." is not unique`. The move needs ownership of the overload and the `CREATE` privilege on the target schema, which must not already hold a function or procedure with the same name and arguments. Moving a function into the schema it is already in changes nothing. Views, column defaults, constraints, indexes and bodies with `RETURN` or `BEGIN ATOMIC` that call the function follow it. A macro, and a function whose body is a string, look for the name they were written with.

## Overloading

It is possible to overload a macro based on the types or the number of its parameters; this works for both scalar and table macros.

When several overloads can take a call, it goes, as in PostgreSQL, to the one with the most parameters of exactly the types of its arguments. Among equals it goes to the one with the most preferred types: `double precision` for numbers, `text` for strings, `timestamp with time zone` for dates and times. A value without a type, such as `'1'`, `NULL` or a parameter `$1` whose type the client leaves open, counts as a text if one of these overloads takes a text there, and otherwise as the preferred type of the group they all take:

<SqlLogicTest id="reference/sql/statements/create-macro/overload_choice" />

When that leaves more than one, the overload whose types are closest to the arguments takes the call. For a number, `bigint` is closest, then `integer`, `hugeint`, `double precision` and `numeric`, and `json` is the last choice. A value without a type is closer to a number than to a date or a boolean. Of equal ones the first on the `search_path` takes it. Equal ones in one schema fail with `f() has multiple overloads that match the supplied arguments`.

A procedure runs with [`CALL`](./call.md), a function from a query. Functions and procedures share one set of signatures: `CREATE`, `RENAME TO` and `SET SCHEMA` refuse to give a function the name and arguments of a procedure in the same schema, and the other way round.

`DROP`, `ALTER`, [`COMMENT ON`](./comment-on.md), `GRANT` and `REVOKE` name the kind of routine they act on: the `PROCEDURE` forms refuse a function with `name(...) is not a procedure`, the `FUNCTION` forms refuse a procedure with `name(...) is not a function`, and the `ROUTINE` forms take either. A routine that doesn't exist is reported as `function name(...) does not exist`, or `could not find a function named "..."` when the statement gives no argument list, with `procedure` for the `PROCEDURE` forms.

An argument list after the name picks one overload. A parameter declared without a type is `ANY` in that list, or `unknown`, the name the catalog shows for it. `DROP` with a list keeps the other overloads:

<SqlLogicTest id="reference/sql/statements/create-macro/example_049" />

`ALTER FUNCTION`, `ALTER PROCEDURE` and `ALTER ROUTINE` rename a function with `RENAME TO` and change its owner with `OWNER TO`, for the overload the argument list after the name names, or for the function's only overload when the list is left out; with several overloads and no list, the statement fails with `function name "..." is not unique`. A renamed overload joins the overloads of its new name, and `RENAME TO` fails with `function name(...) already exists in schema "..."` when the new name has an overload with the same arguments. A renamed overload keeps its `oid`, and what follows a function into [another schema](#moving-to-another-schema) follows its new name too.

They also change `SECURITY DEFINER` or `SECURITY INVOKER`, `IMMUTABLE`, `STABLE` or `VOLATILE`, `STRICT` or `CALLED ON NULL INPUT`, and `SET search_path` (`RESET search_path` or `RESET ALL` removes it), for the overload the argument list names, or for the function's only overload when the list is left out; with several overloads and no list, the statement fails with `function name "..." is not unique`. Only the function's owner or a superuser may do it. `COST`, `ROWS`, `PARALLEL` and `LEAKPROOF` are accepted and ignored. A procedure takes none of these four, no volatility and no `STRICT`: `CREATE PROCEDURE` and `ALTER PROCEDURE` fail with `invalid attribute in procedure definition`.

```sql
ALTER FUNCTION add_tax(numeric) SECURITY DEFINER STABLE;
```

By providing overloads we can have both `add_x(a, b)` and `add_x(a, b, c)` with different function bodies.

<SqlLogicTest id="reference/sql/statements/create-macro/example_016" />

<SqlLogicTest id="reference/sql/statements/create-macro/example_017" />

<SqlLogicTest id="reference/sql/statements/create-macro/example_018" />

<SqlLogicTest id="reference/sql/statements/create-macro/example_019" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

Macros allow you to create shortcuts for combinations of expressions. The following macro uses `b`, which is not one of its parameters, so the statement fails:

<SqlLogicTest id="reference/sql/statements/create-macro/example_020" />

This works:

<SqlLogicTest id="reference/sql/statements/create-macro/example_021" />

Usage example:

<SqlLogicTest id="reference/sql/statements/create-macro/example_022" />

However, this fails:

<SqlLogicTest id="reference/sql/statements/create-macro/example_023" />

Macros can have default parameters.

`b` is a default parameter:

<SqlLogicTest id="reference/sql/statements/create-macro/example_024" />

The following will result in 42:

<SqlLogicTest id="reference/sql/statements/create-macro/example_025" />

The order of named parameters does not matter:

<SqlLogicTest id="reference/sql/statements/create-macro/example_026" />

<SqlLogicTest id="reference/sql/statements/create-macro/example_027" />

When macros are used, they are expanded (i.e., replaced with the original expression), and the parameters within the expanded expression are replaced with the supplied arguments. Step by step:

The `add_pair` macro we defined above is used in a query:

<SqlLogicTest id="reference/sql/statements/create-macro/example_028" />

First, `add_pair` is replaced with its definition of `a + b`:

<SqlLogicTest id="reference/sql/statements/create-macro/example_029" hideResult />

Then, the parameters are replaced by the supplied arguments:

<SqlLogicTest id="reference/sql/statements/create-macro/example_030" />

An argument that the expression uses more than once is evaluated once for each row, and only for the rows where the expression reads it, such as the taken branch of a `CASE`, including inside a lambda, where it is evaluated only for the elements that read it:

<SqlLogicTest id="reference/sql/statements/create-macro/example_041" />

A volatile argument such as `random()` or `nextval('s')` is no exception: the expression sees one value of it for each row:

<SqlLogicTest id="reference/sql/statements/create-macro/example_043" />

A macro used as a predicate in `WHERE` or in a join condition is planned like the expression it expands to, so it can filter a table scan, use an index or make a hash join.

In a macro whose body contains a subquery, an aggregate over a parameter aggregates the rows of the subquery it is written in:

<SqlLogicTest id="reference/sql/statements/create-macro/example_042" />

An argument is evaluated in the calling query: its names are the calling query's columns, an aggregate or window function in it is computed over the rows of the calling query, and a nested call of a macro with a subquery is evaluated once for each row of the calling query, even when the subquery returns no rows. Only an argument that names something the calling query does not have is replaced as written, so that the body can resolve it, such as a column of the table the body reads with `query_table`.

A macro or function whose body is a query or contains a subquery runs that query for each call, so a volatile argument, or a volatile function in the body, gives every row its own value:

<SqlLogicTest id="reference/sql/statements/create-macro/example_046" />

### Text of a Macro

A macro is kept as the text that it was written as. Every call looks up the names in it, through the `search_path` of the session or the one that the macro sets. So a macro finds tables that are younger than itself, and a `*` in it stands for the columns that the table has at that moment. It doesn't follow a table that is renamed and doesn't keep one from being dropped. A call fails while a name is missing:

<SqlLogicTest id="reference/sql/statements/create-macro/macro_text" />

`CREATE MACRO` checks that the text parses and that the names in it exist, as far as this is possible without the types of the parameters that have none. With [`check_function_bodies`](../../settings.md#session-and-postgresql-compatibility) off, it only checks that the text parses. The types and the defaults of the parameters are not part of the text. The names in them are looked up when the macro is created, and what they name can't be dropped before the macro.

The text sees nothing of the query that calls it, apart from the arguments. They are expressions of the calling query, so a macro that calls an aggregate aggregates the rows of that query, and takes `DISTINCT`, `FILTER`, `ORDER BY` and `OVER` as the aggregate does:

<SqlLogicTest id="reference/sql/statements/create-macro/aggregate_macro" />

## Limitations

### Using Subquery Macros

Table macros as well as scalar macros defined using scalar subqueries cannot be used in the arguments of table functions. SereneDB will return an error:

<SqlLogicTest id="reference/sql/statements/create-macro/example_035" />

A scalar subquery made of a single expression, with no `FROM` or other clause, such as `(SELECT 5)`, expands to that expression, so a macro defined with it has no such limitation, unless the expression calls an aggregate, window or set-returning function or contains a subquery. The same limitation keeps a macro or function whose body is a query, such as one that reads a table, out of `CHECK` constraints, `DEFAULT` values, generated columns and index expressions.


### Recursive Functions

Defining recursive functions is not supported. A recursive macro expands until the expansion runs out of stack, and the statement fails with `stack depth limit exceeded`. For example, the following macro, which calls itself, fails:

<SqlLogicTest id="reference/sql/statements/create-macro/example_031" />

### Function Chaining on the First Function

Macros support the dot operator for function chaining on the first function. For example, the following macro uses the `lower` function in the conventional form:

<SqlLogicTest id="reference/sql/statements/create-macro/example_032" />

Rewriting `lower(s)` to use function chaining works as well:

<SqlLogicTest id="reference/sql/statements/create-macro/example_033" />

### Viewing the List of Macros and Table Macros

You can use the following query to display the list of macros and table macros:

<SqlLogicTest id="reference/sql/statements/create-macro/example_034" />
