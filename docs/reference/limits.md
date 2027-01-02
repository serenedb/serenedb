---
redirect_from:
    - /docs/configuration/limits
title: "Limits: columns, parameters and string sizes"
sidebar_label: Limits
description: "Look up SereneDB's limits, such as 32767 columns per result, 65535 parameters per statement and 4 GB per string, and what happens past them."
split: page
sidebar_position: 3
---

This page contains SereneDB's built-in limit values. To check the value of a setting on your system, use the `current_setting` function. [Error codes](./error-codes.md#class-54-program-limit-exceeded) lists the codes of the errors a query gets past a limit.

## Limit Values

| Limit | Default value | Configuration option | Comment |
|---|---|---|---|
| Array size | 100000 | - | The size `n` of a fixed-size array type `type[n]`; a list (`type[]`) has no such limit. |
| BLOB size | 4 GB | - | |
| Bit string size | 4 GB | - | About 34 billion bits. |
| Columns of a result | 32767 | - | A query whose result has more columns, or a `COPY ... (FORMAT binary)` to a file of more columns, fails with `row exceeds maximum allowed number of columns (32767)` (SQLSTATE `54000`) before it sends anything. A `text` `COPY` to a file has no such limit. |
| Columns of a `COPY` over the wire | 14996 | - | `COPY ... FROM STDIN` and `COPY ... TO STDOUT` of more columns fail with `row exceeds maximum allowed number of columns (14996)` (SQLSTATE `54000`) before they send anything, and the connection stays usable. The message that starts such a `COPY` carries two bytes per column, and libpq reads none longer than 30,000 bytes. |
| Memory allocation for a vector | 128 GB | - | |
| Memory use | 80% of available memory, less on small machines | [`memory_limit`](./settings.md#memory-limit) | Some operations use memory beyond this limit: see [Out-of-memory issues](../analytics/performance/memory.md). |
| Message from a client | 64 MiB | `--pg_max_message_bytes` server flag | One message, such as the text of a statement or a bound parameter value. A larger message closes the connection with `incoming message exceeds maximum size`. `COPY ... FROM STDIN` streams its data and is not limited. |
| Nesting depth | Stack of the thread | - | A statement whose expressions, subqueries, joins, set operations or types nest deeper than the stack of the thread running it can hold fails with `stack depth limit exceeded` (SQLSTATE `54001`), as does nesting that builds up while it runs, such as a recursive macro's expansion, a nested JSON document or a geometry nested in collections. The stack has the size of the system's limit (`ulimit -s`) at the server's start, at least 8 MB. |
| Parameters of a statement | 65535 | - | The PostgreSQL wire protocol counts a statement's parameters in 16 bits: describing a statement with more fails with `statement exceeds maximum allowed number of parameters (65535)` (SQLSTATE `54000`), and it cannot be bound. |
| Row sent to a client | 2147483647 bytes | - | A larger row fails with `row exceeds maximum allowed message length (2147483647 bytes)`. In text format, a `BLOB` takes about twice its size, as `bytea_output` is `hex`. |
| Table write memory | 256 MiB | [`segment_memory_max`](../search/visibility-and-maintenance.md#write-memory) | Per table, the committed rows, deletes and in-place updates it holds in memory before writing them to disk; a writing transaction adds up to `compaction_floor_segment_bytes` (2 MiB) of its own rows for a serial write, `segment_memory_max` x threads for a parallel one. |
| String size | 4 GB | - | A function whose result would be longer fails with `Cannot create a string of size: ...` (SQLSTATE `54000`); inside `TRY` the result is `NULL`. |
| Temporary directory size | 90% of available disk space | [`max_temp_directory_size`](./settings.md) | Unlimited when the available disk space cannot be read. |
| Token positions in an indexed value | 2147483647 | - | For a column of an inverted index whose dictionary records `position`. A value with more tokens is not indexed: the statement fails with `the document has more than 2147483647 token positions`. A [phrase](./sql/functions/search/full-text.md#ts_phrase) spans at most as many positions. |
| Value in a row of output | 4 GB | - | What one value takes in a row sent to a client or written by `COPY` as CSV, text, JSON or binary. A larger value fails with `Cannot create a string of size: ...` (SQLSTATE `54000`). In text format, a `BIT` takes a byte per bit and a `BLOB` about twice its size. In binary format, a `BIT` can have 2147483640 bits, as in PostgreSQL. A longer one fails with `bit string length exceeds the maximum allowed (2147483640)` (SQLSTATE `54000`). |
| `VARIANT` value | 4 GB | - | A value that takes more as a `VARIANT` fails with `Cannot convert value to VARIANT: encoded row size exceeds the maximum supported 4294967295 bytes` (SQLSTATE `54000`). |

## Size of a database {#size-of-database-files}

A database has no size limit of its own: the disks and file systems that hold its tablespaces set the limit.
