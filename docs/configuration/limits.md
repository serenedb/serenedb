---
layout: docu
title: Limits
split: page
---

This page contains SereneDB's built-in limit values. To check the value of a setting on your system, use the `current_setting` function.

## Limit Values

| Limit | Default value | Configuration option | Comment |
|---|---|---|---|
| Array size | 100000 | - | The size `n` of a fixed-size array type `type[n]`; a list (`type[]`) has no such limit. |
| BLOB size | 4 GB | - | |
| Memory allocation for a vector | 128 GB | - | |
| Memory use | 80% of RAM | [`SET GLOBAL memory_limit`](../sql/statements/set/index.md#memory-limit) | Covers the buffer manager and SereneDB's memory that grows with the data: search index writes, builds, merges and queries, ranked and vector search candidates, metric and AI aggregates. A statement that needs more fails with an out-of-memory error; leave some headroom for what it doesn't count, such as connection buffers. Startup replays the logs within this limit too. |
| Memory use of a session | The server's limit | [`SET memory_limit`](../sql/statements/set/index.md#memory-limit) | A session or transaction value of `memory_limit`, within the server's: the memory its statements hold for search index queries and for joins, aggregations and sorts. Search index writes count against the server's limit only. A statement that needs more fails with `failed to allocate data of size ... (the session's memory limit: ... used)`; joins, aggregations and sorts write to the temporary directory first when one is set. |
| Message from a client | 64 MiB | `--pg_max_message_bytes` server flag | One message, such as the text of a statement or a bound parameter value. A larger message closes the connection with `incoming message exceeds maximum size`. `COPY ... FROM STDIN` streams its data and is not limited. |
| Nesting depth | Stack of the thread | - | A statement whose expressions, subqueries, joins, set operations or types nest deeper than the stack of the thread running it can hold fails with `stack depth limit exceeded` (SQLSTATE `54001`), as does nesting that builds up while it runs, such as a recursive macro's expansion or a nested JSON document. |
| Row sent to a client | 2147483647 bytes | - | A larger row fails with `row exceeds maximum allowed message length (2147483647 bytes)`. In text format, a `BLOB` takes about twice its size, as `bytea_output` is `hex`. |
| Table write memory | 256 MB | [`segment_memory_max`](../sql/indexes/inverted/maintenance.md#write-memory) | Per table, the committed rows, deletes and in-place updates it holds in memory before writing them to disk; a writing transaction adds up to `compaction_floor_segment_bytes` (2 MB) of its own rows for a serial write, `segment_memory_max` x threads for a parallel one. |
| String size | 4 GB | - | A function whose result would be longer fails with `Cannot create a string of size: ...` (SQLSTATE `54000`); inside `TRY` the result is `NULL`. |
| Temporary directory size | 90% of available disk space | [`max_temp_directory_size`](./overview.md) | Unlimited when the available disk space cannot be read. |

## Size of Database Files

A database file has no size limit of its own: the disk and the file system that hold it set the limit.
