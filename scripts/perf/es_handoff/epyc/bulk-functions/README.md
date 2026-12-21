# Elasticsearch bulk writes and ID matching

These measurements cover the HTTP endpoints in serenedb/serenedb#3951. The [main comparison](summary.csv) uses the PR baseline and the build before HTTP and SQL shared the writer. A [separate comparison](parent.csv) isolates the changes since the previous PR head. Every build ran on the same AMD EPYC 9R45 host.

| Build | Source | Purpose |
|---|---|---|
| worker | [fe855fe1](https://github.com/serenedb/serenedb/commit/fe855fe12caf9911c02efc83751b4f07129a4633) | PR baseline |
| fields | [1d5d3e83](https://github.com/serenedb/serenedb/commit/1d5d3e831aff4fab9f22ce955e775dc01c4b10b1) | Before sharing writes |
| apply7 | [e1845589](https://github.com/serenedb/serenedb/commit/e1845589a4e69c3b371a3c37563a772447bde225) | Shared writer, identical production code to 7eb42de0 |
| rawkey | [55b11862](https://github.com/serenedb/serenedb/commit/55b118621dedece844903c282b3109efc3b43b89) | Final build |

## Checking the results

Run `python3 verify-results.py` from this directory. The script checks build order, individual request latencies, server counters, host idle and sample counts. It reconstructs the summaries and checks the scan benchmarks and profiles. Python 3.11 or newer is sufficient.

The main series covers 21 workloads. The short series covers three more with 64 requests per run. Each workload uses all six build orders. The matching series compares nine workloads with the previous PR head, alternating which build runs first. Every run starts with a fresh database. If any initial six-pair median is lower than a comparison build, both additional six-pair series for that workload are included. Results from separate client counts, request counts and compaction settings stay separate.

- The median throughput change uses the ratio of actions per second within each pair. The absolute rate, cycles and instructions are medians across the runs of that build. Every input action counts, including failed creates and missing deletes.
- Pooled p99 uses every request on the given workload and build, including the first request on every connection. It takes the sample at zero-based index floor(0.99 n) in the sorted latencies. Numbered files contain the wall-clock intervals and latencies in nanoseconds.
- The [compaction control](control-pairs.csv) measures automatic IDs with compaction disabled. The [single-client control](serial-pairs.csv) measures random IDs with one client. Both controls are excluded from the main comparison.
- [Scan timings](micro.csv) give elapsed nanoseconds per iteration for four alternating pairs. [Fixed iteration runs](fixed.csv) include whole-process user-space counters and startup. Lower elapsed times are faster.
- [Main profiles](profiles.csv) and [matching profiles](matching-profiles.csv) count samples during HTTP traffic. [Main symbols](symbols.csv) and [matching symbols](matching-symbols.csv) contain selected inclusive and self percentages of worker CPU cycles, including the edges of each recording. Each workload and build has two profiles, separate from the timed comparisons.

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

Follow the [EPYC setup and input preparation](../README.md#repeating-the-sql-experiments) through the fields series. Build the four commits above with the native perf preset, Clang 23, full debug info and frame pointers. Use `<build>-bin/serenedb` in the measurement directory and link `<build>-bin/serened` to it. Reserve CPUs 8-23 on an idle host. Scan measurements use CPUs 8-15. Use 32 database threads, default compaction and eight persistent HTTP clients for the main runs. Keep other builds and tests off the host.

Set `KIT` to the absolute path of `scripts/perf/es_handoff` in a fresh copy. Run the following in the measurement directory. The last command replaces the results in that copy. Omit suffixed series with no lower medians from that command.

```bash
tools="$KIT/epyc/sql-writes"
report="$KIT/epyc/bulk-functions"
cp "$tools/apply-perf" "$tools/fixed-scans" "$KIT/epyc/results.py" .
cp "$tools/apply-writes.py" harness/
taskset -c 8-23 bash apply-perf rawkey matching micro matching1 matching2 feedprofile
taskset -c 8-23 bash apply-perf rawkey matrix short matrix1 short1 matrix2 short2
taskset -c 8-23 bash apply-perf rawkey control profile largeprofile
taskset -c 8-23 bash fixed-scans rawkey
python3 "$report/verify-results.py" "$PWD" rawkey matching matching1 matching2 matrix short matrix1 short1 matrix2 short2 control serial
```
