# Explicit IDs and source storage

The [HTTP comparison](summary.csv) includes 684 runs on an AMD EPYC 9R45. Twenty-one main workloads and three short workloads used all six build orders. A lower initial throughput median against either reference triggered two more sets of six pairs on that workload. The summary includes all pairs.

| Build | Source | Purpose |
|---|---|---|
| worker | [fe855fe1](https://github.com/serenedb/serenedb/commit/fe855fe12caf9911c02efc83751b4f07129a4633) | PR baseline |
| fields | [1d5d3e83](https://github.com/serenedb/serenedb/commit/1d5d3e831aff4fab9f22ce955e775dc01c4b10b1) | Before sharing writes |
| hitbound | [9d1d3dac](https://github.com/serenedb/serenedb/commit/9d1d3dac95b392e1ce4f547b3cf22520e6233c5a) | Build at the start of profiling |
| sourceview | [b307b858](https://github.com/serenedb/serenedb/commit/b307b858f24bfb7e7576c4d1f8ca8ef91b71ca2d) | Shared source storage and unmasked term counts |
| nearest | [1ef946ce](https://github.com/serenedb/serenedb/commit/1ef946cec7ce9c2c133caed1c7f7dfc4b2d75c80) | Final build |

## Profiles of the slower cases

The timed comparison improved on the three explicit-ID workloads, with median paired gains of 1.86% for compact actions, 3.43% with extra whitespace and 10.38% for 256,000 actions. Compact and large p99 fell, while spaced p99 rose from 4.692 to 4.805 ms.

In separate profiles, all 24 explicit-ID captures stayed on the direct insert path. The table shows median estimated user cycles per action against the build before sharing writes. Merge and compression costs vary independently of the scan.

| Workload | Document scan, reference -> final | Key checks, reference -> final | All samples, reference -> final |
|---|---:|---:|---:|
| Compact, 500 | 876 -> 754 | 774 -> 738 | 12,218 -> 13,078 |
| Spaced, 500 | 867 -> 774 | 772 -> 730 | 12,100 -> 11,882 |
| Explicit, 256,000 | 933 -> 794 | 1,126 -> 616 | 8,594 -> 7,660 |

The [eight-workload comparison](cost-pairs.csv) measures shared source storage and unmasked term counts together. The [four-workload comparison](boundscheck-pairs.csv) isolates skipping gaps across all sorted key cursors. The latter won all 24 pairs against sourceview. Median throughput rose 5.58% at 256,000 explicit IDs, 0.81% with 16,000 mixed IDs, 8.76% at 19 MiB and 17.32% at 96 MiB. Both comparisons are separate from the main table.

[CPU time and scheduler wait](resources.csv) give the standalone medians for the pre-sharing and final builds alongside the median of the percentage changes within pairs. These summaries can differ in sign. Scheduler wait accumulates over all server threads. A longer wait on one thread can overlap work on another.

## The two lower medians

The [additional profiles](grouped-profiles.csv) and [worker symbols](grouped-symbols.csv) contain four independent pairs each for the two workloads with lower throughput against fields. Neither workload shows a consistent increase in scan cost.

- One missing delete and 499 automatic IDs lost 1.20% in median paired throughput, with seven wins in 18 pairs. The range was -6.13% to +13.80%. Median server scheduler wait rose from 34.66 to 58.57 ms. In the separate profiles, the parser's inclusive worker share fell from 1.93% to 0.72%. On the final build, statement preparation accounted for 19.71% and commit preparation for 21.17%. The total sampled cycles per action fell from 9,410 to 8,830, with less concurrent merge activity.
- Rotating field order lost 0.20%, with eight wins in 18 pairs. The range was -4.48% to +6.72%. The scan used an estimated 1,003 cycles per action versus 1,042 for the reference. Total sampled cycles fell from 12,534 to 12,241. The uninstrumented runs used 34,697 instructions per action versus 34,427.

The timings include overlapping server work. The profiles cannot attribute either wall-time difference to one function. In particular, the HTTP session also drives database execution and commit.

The [initial profiles](before-profiles.csv) and [final profiles](explicit-profiles.csv) each include an independent set of reference runs with the same input. Each set has four pairs per explicit-ID workload and two pairs per control, with both build orders represented equally. The controls use one client for random IDs and disable compaction for 2.7 MiB requests. Cycle estimates divide sampled user-mode periods within the request interval by the number of input actions. The [initial](before-symbols.csv) and [final](explicit-symbols.csv) worker symbol percentages include called functions and can overlap. A symbol below the 0.2% report threshold can be absent.

In the [initial](before-tails.csv) and [final](explicit-tails.csv) tail samples, `tail=1` covers the union of intervals when at least one request in the slowest 1% of its run was outstanding. The other intervals have `tail=0`. The two groups together account for all samples during the requests. Merges include in-memory merges. Compression can overlap merges. The eight clients run concurrently, so a sample can belong to a different request or a background task.

## Checking the results

Run `python3 verify-results.py` from this directory. The script checks build order, individual request latencies, server counters, host idle and sample counts. It reconstructs the summaries and checks the scan benchmarks and profiles.

- The median throughput change uses the ratio of actions per second within each pair. The absolute rate, cycles and instructions are medians across the runs of that build. Every input action counts, including failed creates and missing deletes.
- Pooled p99 uses every request on the given workload and build, including the first request on every connection. It takes the sample at zero-based index floor(0.99 n) in the sorted latencies. Numbered files contain the wall-clock intervals and latencies in nanoseconds.
- The [compaction control](control-pairs.csv) measures automatic IDs with compaction disabled. The [single-client control](serial-pairs.csv) measures random IDs with one client. Both controls are excluded from the main comparison.
- [Scan timings](micro.csv) give elapsed nanoseconds per iteration for four alternating pairs. [Fixed iteration runs](fixed.csv) include whole-process user-space counters and startup. Lower elapsed times are faster.
- [Profiles](profiles.csv) count samples during HTTP traffic. [Symbols](symbols.csv) contain selected inclusive and self percentages of worker CPU cycles, including the edges of each recording. Each workload and build has two profiles, separate from the timed comparisons.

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

Follow the [EPYC setup and input preparation](../README.md#repeating-the-sql-experiments) through the fields series. Build the commits above with the native perf preset, Clang 23, full debug info and frame pointers. Use `<build>-bin/serenedb` in the measurement directory and link `<build>-bin/serened` to it. Reserve CPUs 8-23 on an idle host. Scan measurements use CPUs 8-15. Use 32 database threads, default compaction and eight persistent HTTP clients for the main runs. Keep other builds and tests off the host.

Set `KIT` to the absolute path of `scripts/perf/es_handoff` in a fresh copy. Run the following in the measurement directory. The last command replaces the results in that copy. Omit suffixed series with no lower medians from that command.

```bash
tools="$KIT/epyc/sql-writes"
report="$KIT/epyc/explicit-ids"
cp "$tools/apply-perf" "$tools/fixed-scans" "$KIT/epyc/results.py" .
cp "$tools/apply-writes.py" harness/
taskset -c 8-23 bash apply-perf hitbound explicitprofile singleprofile
taskset -c 8-23 bash apply-perf sourceview cost
taskset -c 8-23 bash apply-perf nearest boundscheck
taskset -c 8-23 bash apply-perf nearest explicitprofile singleprofile
taskset -c 8-23 bash apply-perf nearest micro matrix short matrix1 short1 matrix2 short2
taskset -c 8-23 bash apply-perf nearest control profile largeprofile
taskset -c 8-23 bash fixed-scans nearest
taskset -c 8-23 bash apply-perf nearest groupedprofile
python3 "$report/verify-results.py" "$PWD" nearest matrix short matrix1 short1 matrix2 short2 control serial
```
