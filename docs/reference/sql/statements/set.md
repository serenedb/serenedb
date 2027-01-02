---
redirect_from:
    - /docs/sql/statements/set
title: SET / RESET
description: "Change configuration options with SET and reset them with RESET at GLOBAL, SESSION or LOCAL scope. Set custom parameters such as app.tenant."
split: headings
sidebar_position: 36
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './set.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `SET` statement modifies the provided SereneDB [configuration option](../../settings.md) at the specified scope. To store a value of your own for the session and read it in queries, use [`SET VARIABLE`](./set-variable.md) instead.

## Examples

Update the `memory_limit` configuration value:

<SqlLogicTest id="reference/sql/statements/set/example_001" />

Run the queries of the current session on `1` thread:

<SqlLogicTest id="reference/sql/statements/set/example_002" />

Or use the `TO` keyword:

<SqlLogicTest id="reference/sql/statements/set/example_003" />

Change configuration option to default value:

<SqlLogicTest id="reference/sql/statements/set/example_004" />

Retrieve configuration value:

<SqlLogicTest id="reference/sql/statements/set/example_005" />

Set the default collation for the session:

<SqlLogicTest id="reference/sql/statements/set/example_006" />

### Set a Global Variable

Set the default sort order globally:

<SqlLogicTest id="reference/sql/statements/set/example_007" />

Size the thread pool of the whole instance to `4` threads:

<SqlLogicTest id="reference/sql/statements/set/example_008" />

`GLOBAL` settings persist across the whole instance and outlive the session that set them, so reset them with `RESET GLOBAL` once the override is no longer needed:

<SqlLogicTest id="reference/sql/statements/set/example_009" />

<SqlLogicTest id="reference/sql/statements/set/example_010" />

### Threads

What `threads` changes depends on the scope it is set in. `SET GLOBAL threads` sizes the pool of worker threads the whole instance runs queries on. The pool holds at most `1024` threads: a larger `SET GLOBAL threads` is an error, and on a machine with more CPU cores the pool starts with `1024`. A session value (`SET threads`, `SET SESSION threads`) or a transaction value (`SET LOCAL threads`) leaves the pool alone and caps how many of its threads each query of that session or transaction runs on; a cap larger than the pool has no effect until the pool grows. `SHOW threads` returns the cap when one is set and the pool size otherwise. `RESET threads` drops the session's cap, `RESET GLOBAL threads` sizes the pool back to the size the server started with.

Run the queries of one transaction on at most `2` threads:

<SqlLogicTest id="reference/sql/statements/set/example_011" />

### Async threads

`async_threads` caps how many async tasks, such as reads of remote files, a query runs at once. `-1`, the default, picks the cap automatically: four times the number of CPU cores, at most `256`. `0` runs the I/O of a query on the threads that run the query. It takes the same three scopes as `threads`: `SET GLOBAL async_threads` sets the value for every session that has not set its own, and a session value (`SET async_threads`, `SET SESSION async_threads`) or a transaction value (`SET LOCAL async_threads`) sets it for the queries of that session or transaction. `SHOW async_threads` returns the value in effect. `RESET async_threads` drops the session's value, `RESET GLOBAL async_threads` sets the global value back to `-1`.

Run the I/O of one transaction's queries without async tasks:

<SqlLogicTest id="reference/sql/statements/set/example_012" />

### Time Zone

`SET TIME ZONE` sets the `TimeZone` option. It takes a zone name such as `'Europe/Berlin'` or `'UTC'`, a number of hours east of Greenwich such as `5` or `-3.5`, or an interval such as `INTERVAL '+05:30' HOUR TO MINUTE` or `INTERVAL '5' HOUR` for a fixed offset east of Greenwich. A zone name that ends in an offset, such as `'+05:00'` or `'UTC+5'`, counts hours west of Greenwich, as POSIX time zone names do. A zone the server does not know is an error, and so is a number or interval of 24 hours or more either way. `SET LOCAL TIME ZONE` and `SET SESSION TIME ZONE`, like `SET LOCAL SCHEMA` and `SET SESSION SCHEMA`, take the scope as the other options do.

<SqlLogicTest id="reference/sql/statements/set/time_zone" />

### Client Encoding

`SET NAMES 'UTF8'` sets the `client_encoding` option, and `SET NAMES DEFAULT` or `SET NAMES` alone resets it. `UTF8` is the only encoding, so any other name is an error. `SET LOCAL NAMES` and `SET SESSION NAMES` take the scope.

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

`SET` updates a SereneDB configuration option to the provided value.

## `RESET`

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

A plain `RESET` works at the option's default scope, like a plain `SET`. For an option whose scope is the session, it returns the value the session started with: the value the client set when it connected, as a connection parameter such as `application_name` or in `options`, and otherwise the server-wide value. For an option whose scope is `GLOBAL`, it acts as `RESET GLOBAL`, which returns the server-wide value to the one the server started with. `RESET SESSION` drops only the session's own value. `RESET ALL` resets every option of the session except `role` and `session_authorization`. `SET SESSION AUTHORIZATION` also sets `role` to `none`, and `RESET SESSION AUTHORIZATION`, or `SET SESSION AUTHORIZATION DEFAULT`, resets `role` too.

## Scopes

Configuration options can have different scopes:

-   `GLOBAL`: Configuration value is used (or reset) across the entire SereneDB instance. Only a superuser can set or reset a `GLOBAL` value, also through a plain `SET` or `RESET` of an option whose default scope is `GLOBAL`. Such a change applies at once and can't be rolled back, so it fails inside a transaction block with `parameter "<name>" is global and cannot be set inside a transaction`.
-   `SESSION`: Configuration value is used (or reset) only for the current session attached to a SereneDB instance.
-   `LOCAL`: Configuration value is used only until the current transaction ends, then the session value returns. Outside a transaction block the statement is its own transaction: `SET LOCAL` warns `SET LOCAL can only be used in transaction blocks` and changes nothing, and `set_config(name, value, true)` sets the value for the rest of the statement that calls it. A statement that fails also undoes what `set_config` set in it.

When not specified, the default scope for the configuration option is used; the Scope column of [All settings](../../settings.md#configuration-reference) gives it for each option. The `sdb_` search settings and `integer_division` default to the session. Engine options such as `default_null_order` and `preserve_insertion_order` default to `GLOBAL`, so a plain `SET` changes them for every session on the server; write `SET SESSION` to keep the change to your own. A few options, such as `temp_directory`, exist only globally: `SET SESSION` and `SET LOCAL` refuse them with `parameter "<name>" cannot be set locally`. `threads`, `async_threads` and `memory_limit` take all three scopes, see [Threads](#threads), [Async threads](#async-threads) and [Memory limit](../../settings.md#memory-limit).

Only a superuser may change an option at the `GLOBAL` scope, whether written explicitly or taken as the option's default; anyone else gets `permission denied to set parameter "<name>"`. The Context column of [All settings](../../settings.md#configuration-reference) gives the options that require a superuser at every scope. To give sessions a starting value, store it for a role or a database, as [Defaults for roles and databases](../../../operate/configure.md#defaults-for-roles-and-databases) shows.

## Custom parameters

A name of two or more simple identifiers separated by dots, such as `app.tenant` or `request.path`, that no configuration option has is a custom parameter. Applications use custom parameters to pass context, such as the current tenant or request, to the SQL they run. Any role may set one with `SET`, `SET LOCAL` or `set_config()` and read it with `SHOW` or `current_setting()`; the value is text, and every session has its own:

<SqlLogicTest id="reference/sql/statements/set/example_013" />

- Before a session first sets a custom parameter, `current_setting('app.region')` and `SHOW app.region` fail with `unrecognized configuration parameter "app.region"`, and `current_setting('app.region', true)` returns `NULL`.
- Once set, the parameter keeps existing for the rest of the session. `RESET`, `RESET ALL`, `DISCARD ALL` and `SET ... TO DEFAULT` set it to an empty string. A rolled back `SET` and the end of a `SET LOCAL` restore its previous value, an empty string if it had none.
- `SET GLOBAL` refuses custom parameters, and `pg_settings` does not list them.
- `ALTER ROLE` and `ALTER DATABASE ... SET` store a custom parameter for the sessions that log in as the role or to the database. Only a superuser can store one; any other role gets `permission denied to set parameter "name"`.
- A name with a dot whose parts are not simple identifiers, such as `app..tenant`, fails with `invalid configuration parameter name`.
- `SET` takes a single value for a custom parameter; more fail with `SET name takes only one argument`.

## Configuration

See [All settings](../../settings.md#configuration-reference) for the full list of configuration options.
