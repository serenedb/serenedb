# Sorted key lookup experiment for Elasticsearch writes

**Rejected for serenedb/serenedb#3951.** The [direct HTTP comparison](parent.csv) lost 4.24% on random IDs, 1.06% on the explicit feeder and 0.64% on half replacements across 18 pairs each. The SQL insert tests took 2.62% and 6.04% less time for 500 and 2,048 new keys against 8,192 existing keys, but took 0.33% longer for 500 incoming keys against 16 existing keys. The PR keeps the existing implementation of `KeyProbe::FirstMatchSorted`. The [separate measurements for KeyProbe::Sorted](../README.md#sorted-segment-keys) concern a different path in the PR.

The servers were built with Clang 23, the native perf preset, debug information and frame pointers on one AMD EPYC 9R45 host. Each server used 32 database threads. CPUs 8-23 were reserved and the scan benchmarks used CPUs 8-15.

| Build | Source | Role |
|---|---|---|
| worker | [fe855fe1](https://github.com/serenedb/serenedb/commit/fe855fe12caf9911c02efc83751b4f07129a4633) | HTTP baseline before the SQL and storage changes |
| fields | [1d5d3e83](https://github.com/serenedb/serenedb/commit/1d5d3e831aff4fab9f22ce955e775dc01c4b10b1) | HTTP comparison before sharing write execution with SQL |
| apply7 | [e1845589](https://github.com/serenedb/serenedb/commit/e1845589a4e69c3b371a3c37563a772447bde225) | HTTP and SQL comparison before the sorted key lookup change |
| keyorder | apply7 plus [candidate.diff](candidate.diff) | Rejected candidate |

## Checking the results

Run `python3 verify-results.py` here with Python 3.11 or newer. It reconstructs [summary.csv](summary.csv) from the accepted HTTP runs. It checks request counts, build order, server counters, paired throughput changes, individual timings and pooled p99 latency. All times in the numbered CSVs are in nanoseconds.

- The [24 HTTP workloads](../sql-writes/README.md#workloads) have eight persistent clients, default compaction and a fresh database for every run. Each workload uses all six build orders. A lower median throughput against either comparison build triggers two more sets of six pairs for that workload. The summary includes all observations. The 64-request and 512-request workloads stay separate.
- Rates count actions, including failed creates and missing deletes. The absolute rate is the median across runs. Throughput change is the median of the paired percentage differences. Pooled p99 includes the first request on every connection and uses the sorted request time at zero-based index floor(0.99 n).
- [Compaction disabled](control-pairs.csv) and [one client](serial-pairs.csv) are controls. Both are excluded from the summary. [Worker CPU profiles](profiles.csv) and [selected symbols](symbols.csv) come from separate recordings with eight concurrent clients.
- [Scan timings](micro.csv) give nanoseconds per iteration for the document and metadata benchmarks in four alternating pairs. [Fixed iteration counts](fixed.csv) let us compare the same amount of work with user-space cycle and instruction counters. Counters include process startup.
- The [direct comparison with the parent commit](parent.csv) measures six HTTP workloads involving explicit IDs. Each workload uses six pairs, alternating the order of the two builds. The same rule adds 12 pairs for a lower median. These independent samples stay separate from the 24-workload table.
- [SQL timings](keys.csv) compare prepared inserts into a table with a VARCHAR primary key against the same table contents on every iteration. Keys share a prefix and have random suffixes. Each pair uses a distinct seed and alternates build order. Every sample times just the client call to execute the prepared insert, excluding transaction setup and rollback. For each of six pairs, the first five calls warm up the server. We compare the median of the next 50. The first insert and final rollback are checked by counting rows. A lower elapsed time is faster.

## Reproducing the measurements

Follow the [setup and workload preparation](../README.md#repeating-the-sql-experiments) through the fields series. Set `KIT` to the absolute path of `scripts/perf/es_handoff`. Use a separate checkout of the apply7 revision for keyorder and run `git apply "$KIT/epyc/key-lookups/candidate.diff"` there. Build the four versions with the same configuration. In a fresh measurement directory put each server at `<build>-bin/serenedb` and link `<build>-bin/serened` to it. Reserve the cores and run each step on an idle host without concurrent builds or tests.

```bash
report="$KIT/epyc/key-lookups"
cp "$KIT/epyc/sql-writes/apply-perf" "$KIT/epyc/sql-writes/fixed-scans" "$KIT/epyc/results.py" .
cp "$KIT/epyc/sql-writes/apply-writes.py" harness/
export PATH="$PWD/perf-tools:$PWD/env/bin:$PATH"
export PYTHONPATH="$PWD:$PWD/harness:$PWD/scripts/perf"
export ES_LOCAL_BASIC=$(printf 'postgres:' | base64)
bash check-idle keyorder-keys.check
taskset -c 8-23 python3 "$report/key-probes.py" keyorder
taskset -c 8-23 bash apply-perf keyorder matrix short matrix1 short1 matrix2 short2
taskset -c 8-23 bash apply-perf keyorder control profile largeprofile micro keycheck
taskset -c 8-23 bash fixed-scans keyorder
taskset -c 8-23 bash apply-perf keyorder keycheck1 keycheck2
python3 "$report/verify-results.py" "$PWD" keyorder matrix short matrix1 short1 matrix2 short2 control serial keycheck keycheck1 keycheck2
```

Omit series with no lower medians from the last command. Use a fresh copy of the report directory when collecting new data.
