---
redirect_from:
- /oom
title: "Out-of-Memory Issues: settings to avoid OOM errors"
sidebar_label: Out-of-Memory Issues
description: "Troubleshoot out of memory errors in SereneDB: lower memory_limit and threads, keep preserve_insertion_order off and use smaller column types."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

This page is for queries that fail with an out-of-memory error. When a workload runs but is slow, see the [My Workload Is Slow checklist](./my_workload_is_slow.md) instead.

### Configuration Options

If you are experiencing out-of-memory issues with SereneDB, try tweaking the following configuration options:

* Reduce the number of threads using the `SET threads = ...` command.
* Setting the memory limit lower than the default 80% can help prevent out of memory errors. While this configuration sounds counter-intuitive, it helps because some of SereneDB's operations circumvent the database's buffer manager and thus they can reserve more memory than allowed by the memory limit. If this happens (e.g., SereneDB is killed by the operating system or an OOM reaper process), set the memory limit to just 50-60% of the total system memory by using the `SET memory_limit = '...'` statement. The limit takes an absolute size (e.g., `SET memory_limit = '4GB'`) or a share of the system memory (e.g., `SET memory_limit = '60%'`).
* If your query reads a large amount of data from a file or writes a large amount of data, keep the `preserve_insertion_order` option at its default, `false`: `SET preserve_insertion_order = false`.

In short, try the settings:

<SqlLogicTest id="cookbook/performance/oom/example_001" />

### Schema and Indexes

If you run in a memory-constrained environment, using smaller data types (e.g., `TINYINT`) can reduce the amount of memory and disk space required to complete a query. SereneDB’s bitpacking compression means small values stored in larger data types will not take up larger sizes on disk, but they will take up more memory during processing – hence, using the most restrictive types possible when creating columns is necessary to reduce memory consumption.

An index takes memory and disk of its own, and every write to its table also updates it. [Indexes](./indexing.md#indexes) lists when an index pays off.
