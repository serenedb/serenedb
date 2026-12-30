---
redirect_from:
    - /docs/cookbook/performance/environment
    - /docs/cookbook/performance/oom
    - /docs/guides/performance/environment
    - /docs/preview/guides/performance/environment
    - /docs/stable/guides/performance/environment
    - /oom
title: "Server sizing: memory, CPU, disks and Linux"
sidebar_label: Memory
description: "Size the memory, CPU and disks of a SereneDB server, prepare its Linux system, and fix queries that run out of memory."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

This page helps you choose a machine for SereneDB, prepare its operating system and keep queries within its memory. [Installation](../../get-started/install/index.md#system-requirements) lists the minimum requirements.

<a id="hardware-configuration"></a>

## CPU

SereneDB runs on x86-64 (AMD64) and ARM64 (AArch64) processors and is fast on both. The [CPU requirements](../../get-started/install/index.md#cpu) name the oldest models that work. A query runs on several cores at once, so more cores shorten large scans, aggregations and index builds.

## Memory {#memory}

Plan the memory by the number of threads. SereneDB runs queries on one thread per CPU core by default.

<a id="minimum-required-memory"></a>
<a id="memory-for-ideal-performance"></a>

| Workload | Memory per thread |
| --- | --- |
| Minimum | 125 MB |
| Filters and aggregations | 1 to 2 GB |
| Joins of large tables | 3 to 4 GB |

A server with 16 cores needs at least 2 GB by this rule, and 16 to 64 GB to run at full speed. The queries matter more than the size of the tables: a join in which many rows match many others builds a result far larger than its input.

With less memory, use [fewer threads](../../reference/settings.md#threads):

<SqlLogicTest id="analytics/performance/memory/threads" />

This lasts until the server stops. The `--cpu_threads` flag of `serened` sets the number at startup.

<a id="larger-than-memory-workloads"></a>

### Queries larger than memory

When grouping, joins, sorts and window functions run out of memory, they write part of their data to the [temporary directory](../../reference/settings.md#temp-directory-for-spilling-data-to-disk) and continue. `serenedb shell` does the same, although its database is in memory. These queries take longer, and they depend on a fast disk. With much less than 125 MB per thread, large joins and aggregations can fail with an out-of-memory error.

[Larger-than-memory workloads](./index.md#larger-than-memory-workloads-out-of-core-processing) explains this in detail, and [Out-of-memory errors](#out-of-memory-errors) helps when a query fails.

## Out-of-memory errors

This section is for queries that fail with an out-of-memory error. When a workload runs but is slow, see the [My workload is slow checklist](./index.md#my-workload-is-slow) instead.

<a id="configuration-options"></a>

### Settings that help

If queries run out of memory, try these settings:

* Use fewer threads with `SET threads = ...`.
* Set the memory limit below its [default](../../reference/settings.md#memory-limit), 80% of the memory available to the server or less on small machines. Some operations use memory beyond the limit, so a lower limit leaves room for them. If the operating system or an out-of-memory killer stops the server, set the limit to 50% or 60% of that memory. The limit takes a size, such as `SET GLOBAL memory_limit = '4GB'`, or a share of the available memory, such as `SET GLOBAL memory_limit = '60%'`.
* To keep a heavy query from taking the memory of other sessions, give its session a [limit of its own](../../reference/settings.md#memory-limit) with a plain `SET memory_limit = '...'`.
* For a query that reads or writes a lot of data from or to files, keep `preserve_insertion_order` at its default, `false`: `SET preserve_insertion_order = false`.

This example limits the server to 4 GB and the session to four threads.

<SqlLogicTest id="analytics/performance/memory/example_001" />

### Schema and indexes

Where memory is tight, smaller column types, such as `TINYINT`, lower the memory and disk space a query needs. A small value in a wide type takes little space on disk, but its full width in memory while a query runs, so the narrowest type that fits the data saves memory. [Types](./schema-and-indexes.md#types) has more on choosing them.

An index takes memory and disk of its own, and every write to its table also updates it. [Indexes](./schema-and-indexes.md#indexes) lists when an index pays off.

<a id="local-disk"></a>

## Local disks

Use SSD or NVMe disks. Hard disks work, but they are slow, especially for writes. Format them with ext4 or XFS. On Linux, SereneDB performs best with the [XFS file system](https://www.phoronix.com/review/linux-70-filesystems/4), and it also performs well with others, such as ext4.

<DocCallout type="attention">

SereneDB adds checksums to the write-ahead log and to the metadata of its data files. The rows and index entries themselves have none, so damage by a faulty disk [can go unnoticed](../../operate/upgrades.md). A file system that verifies what it reads, such as ZFS or Btrfs, detects it. Keep [backups](../../operate/backup.md) in any case.

</DocCallout>

<a id="network-attached-disks"></a>

## Network disks

The disk with the server directory has to be reliable, and fast if you load data often or run queries larger than memory.

**Cloud block storage**, such as [AWS EBS](https://aws.amazon.com/ebs/), works for reads and writes. An NVMe disk in the machine itself is faster for loading data and for temporary files.

**Network file systems**, such as [NFS](https://en.wikipedia.org/wiki/Network_File_System) and [SMB](https://en.wikipedia.org/wiki/Server_Message_Block) ([Samba](https://en.wikipedia.org/wiki/Samba_(software))), suit files you only read, such as Parquet files. Don't keep the server directory of a running server on one: writes can be slow, take an unpredictable time and fail with errors from the file system.

## Object storage

The files of tables and inverted indexes can live in an S3 bucket, an S3-compatible store or an Azure Blob Storage container ([Index Storage](../../operate/storage.md)); the write-ahead log (WAL) stays on the local disk. A query reads index data from memory when the cache holds it and from the store otherwise:

* Run the server in the same region as the bucket or container: a query over uncached data waits for a few round trips to the store.
* Give the cache memory (`memory_limit`) for the parts of the indexes that queries touch: it uses the memory queries leave free. A query over cached data runs about as fast as over local files.
* Put the temporary directory (`temp_directory`) on a local SSD or NVMe disk: it keeps blocks evicted from memory, also across restarts of the server, so reading them again costs a disk read instead of a request.

<a id="operating-system"></a>
<a id="glibc-vs-musl-libc"></a>

## Linux

Release builds of SereneDB run on any modern 64-bit Linux distribution. They are statically linked, so the version of the C library doesn't matter. If you have no preference, choose an Ubuntu LTS release, which SereneDB is tested on. On macOS and Windows, run SereneDB in [Docker](../../get-started/install/docker.md).

<a id="file-descriptors-and-memory-maps"></a>

### Open files

SereneDB keeps many files open at once: the write-ahead log, the files of tables and [inverted indexes](../../search/index.md), and the Parquet, CSV and JSON files that queries read. A limit that is too low shows up as `Too many open files` errors under load. The limit is `RLIMIT_NOFILE`, the `Max open files` line of `/proc/<pid>/limits`.

Linux has a soft limit, which a process can raise itself, and a hard limit, which only an administrator can raise. At startup, `serened` raises its soft limit to 65535, or to the hard limit if that is lower. The service of the `.deb` package sets a higher limit (`LimitNOFILE=131072`). For a [shell-script](../../get-started/install/shell-script.md) or [tarball](../../get-started/install/tarball.md) install, raise it in the shell that starts the server:

```sh
ulimit -n 131072
```

### Memory maps

SereneDB maps the files of tables and indexes on local disks into memory. Linux limits the number of maps of a process, to 65530 on most distributions, and a server with many large tables and indexes can reach this limit. Queries that need another map then fail.

The server checks the setting `vm.max_map_count` when it starts and logs a warning if it is below 262144. Raise it with:

```sh
sudo sysctl -w vm.max_map_count=262144
```

To keep the value after a reboot, add the line `vm.max_map_count=262144` to a file in `/etc/sysctl.d/`, or to `/etc/sysctl.conf`. If SereneDB runs in a container, change the setting on the host.

## Memory allocator

SereneDB ships with `jemalloc` as its memory allocator. On a machine with many CPU cores, let the allocator return unused memory to the system in background threads:

<SqlLogicTest id="analytics/performance/memory/allocator" />

The setting is `off` again after the server restarts.

## See also

- [Tune query performance](./index.md#my-workload-is-slow)
- [Memory limit](../../reference/settings.md#memory-limit)
