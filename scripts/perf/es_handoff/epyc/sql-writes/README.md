# Elasticsearch writes from SQL and HTTP

These measurements compare three builds of serenedb/serenedb#3951 on one AMD EPYC 9R45 host. The timings cover the HTTP endpoints. The write function is new, so there is no earlier SQL implementation to compare.

| Build | Source | Purpose |
|---|---|---|
| worker | [fe855fe1](https://github.com/serenedb/serenedb/commit/fe855fe12caf9911c02efc83751b4f07129a4633) | PR baseline before the SQL and storage changes |
| fields | [1d5d3e83](https://github.com/serenedb/serenedb/commit/1d5d3e831aff4fab9f22ce955e775dc01c4b10b1) | Isolate the cost of sharing the insert, replacement and delete logic |
| apply7 | [e1845589](https://github.com/serenedb/serenedb/commit/e1845589a4e69c3b371a3c37563a772447bde225) | Shared writer and SQL table function |

The timed source tree matched the production code and embedded documentation in the final commit.

## Checking the results

Run `python3 report.py` here with Python 3.11 or newer. It checks every paired throughput delta against the wall-clock intervals, the balance of build order, server counters, the request counts and pooled p99 latency. It reconstructs [summary.csv](summary.csv) from the individual samples.

- The main series covers 21 workloads. The short series covers three more with 64 requests per run. Each block contains a run on each build with a fresh database. Each workload uses all six build orders. Runs with different request counts stay separate.
- A lower six-pair median against either comparison build triggers two more complete six-pair series for that workload. The summary includes the original six and all 12 follow-up pairs for those cases. The original measurements remain in the unsuffixed series.
- The [compaction control](control-pairs.csv) measures automatic IDs with table compaction disabled. The [single-client control](serial-pairs.csv) measures the same 512 random-ID requests with one client to isolate concurrent writes. Both are excluded from the default eight-client summary.
- Throughput change is the median of the paired differences in actions per second, expressed as a percentage of the comparison build. The absolute rate and counters are medians across runs. A delete or a failed create counts as one action. Each HTTP run must finish with the expected number of stored documents.
- For p99 we sort all request latencies for the workload and build, including the first request on every connection. We take the entry at zero-based index floor(0.99 n). Each numbered CSV holds one block, with latency and start and end times in nanoseconds.
- [micro.csv](micro.csv) holds the elapsed nanoseconds per iteration for four alternating pairs of the document and metadata scans. Negative changes in elapsed time mean a faster scan. [fixed.csv](fixed.csv) measures four scan workloads with fixed iteration counts and whole-process user-space counters, including startup.
- [profiles.csv](profiles.csv) counts user-cycle samples during HTTP traffic. [symbols.csv](symbols.csv) contains selected inclusive and self percentages from the worker stacks in the perf reports, including the sampled edges of each recording. The two profiles per workload and build are separate from all timed comparisons.

## Workloads

| Name | One request |
|---|---|
| single | One document at `/bench/_doc` |
| cycle | Index, delete and recreate the same 256 IDs |
| present, partial, missing | Delete 500 IDs with all, half or none present |
| replace, conflict | Index or create 500 documents with half their IDs already present |
| groupgen | Delete one missing ID and index 499 documents with automatic IDs |
| feeder, spaced, rotated | 500 explicit IDs with the original field order, extra whitespace or rotating field order |
| g500, random500 | 500 automatic IDs or 500 random explicit IDs |
| mix500, mix16k | Alternate automatic and explicit IDs across 500 or 16,000 actions |
| 2.7m, 19m, 96m | About 2.7, 19 or 96 MiB of documents with automatic IDs |
| e256 | 256,000 explicit IDs |
| tiny64k, tiny8m | 64 KiB or 8 MiB of two-field documents |

## Reproducing the measurements

Use the [EPYC setup and input preparation](../README.md#repeating-the-sql-experiments) through the fields series. Build the three pinned revisions with the same native perf preset, Clang 23, full debug info and frame pointers. Put each server at `<build>-bin/serenedb` in the prepared measurement directory and link `<build>-bin/serened` to it. Keep the 32 database threads, default compaction and eight persistent HTTP clients. Reserve CPUs 8-23 on an idle host and keep builds and other tests off the machine during measurements. The scan driver uses CPUs 8-15.

Run these commands from the measurement directory, with `KIT` set to the absolute path of `scripts/perf/es_handoff`. The last command writes the new measurements in the report directory. Use a fresh copy for each host.

```bash
report="$KIT/epyc/sql-writes"
cp "$report/apply-perf" "$report/fixed-scans" .
cp "$report/../results.py" .
cp "$report/apply-writes.py" harness/
taskset -c 8-23 bash fixed-scans apply7
taskset -c 8-23 bash apply-perf apply7 micro matrix short
taskset -c 8-23 bash apply-perf apply7 matrix1 short1 matrix2 short2
taskset -c 8-23 bash apply-perf apply7 control profile largeprofile
python3 "$report/report.py" "$PWD" apply7 matrix short matrix1 short1 matrix2 short2 control serial
```

Omit series without any lower medians from the last command.
