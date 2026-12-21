# Elasticsearch document writes

The [main results](summary.csv) compare 9d1d3dac with the PR baseline and the build before HTTP and SQL shared the writer. Each of the 24 workloads ran with all six build orders on the same AMD EPYC 9R45 host. Each run starts a fresh server and database. A lower median against either comparison build adds 12 more pairs for that workload. The 500-action random and mixed ID cases also get 12 additional pairs because they previously had the largest slowdowns. All pairs count toward the reported figures.

| Build | Source | Purpose |
|---|---|---|
| worker | [fe855fe1](https://github.com/serenedb/serenedb/commit/fe855fe12caf9911c02efc83751b4f07129a4633) | PR baseline |
| fields | [1d5d3e83](https://github.com/serenedb/serenedb/commit/1d5d3e831aff4fab9f22ce955e775dc01c4b10b1) | Before sharing writes |
| jsonmagic | [a3662d8f](https://github.com/serenedb/serenedb/commit/a3662d8f7a8a10c6d462ad3d6e87f84866dc6d04) | Compile-time enum names and cached result JSON |
| twin | [70627331](https://github.com/serenedb/serenedb/commit/70627331d1927819109ca7b50891fcf0e388e069) | Two action formats per worker |
| hitbound | [9d1d3dac](https://github.com/serenedb/serenedb/commit/9d1d3dac95b392e1ce4f547b3cf22520e6233c5a) | Reuse term comparisons, final build. Production code matches f22463ce |

## Checking the results

Run `python3 verify-results.py` from this directory. The script checks build order, individual request latencies, server counters, host idle and sample counts. It reconstructs the summaries and checks the scan benchmarks and profiles.

The main series covers 21 workloads. The short series covers three more with 64 requests per run. Separate experiments measure [sorted lookups](lookup.csv), [alternating ID formats](alternating.csv) and [response formatting](../enum-names). They do not contribute to the main table. In the lookup comparison, twin and hitbound differ only in term comparisons. The alternating scan compares twin with 55b11862 built with the same benchmark registration, labelled onefmt. It covers one and eight threads and three sizes, with four alternating pairs per case.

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
report="$KIT/epyc/final-writes"
cp "$tools/apply-perf" "$tools/fixed-scans" "$KIT/epyc/results.py" .
cp "$tools/apply-writes.py" harness/
taskset -c 8-23 bash apply-perf hitbound equalcheck equalcheck1 equalcheck2
taskset -c 8-23 bash apply-perf hitbound micro matrix short matrix1 short1 matrix2 short2
taskset -c 8-23 bash apply-perf hitbound control profile largeprofile
taskset -c 8-23 bash fixed-scans hitbound
taskset -c 8-23 bash apply-perf hitbound idsa idsb
for i in 1 2 3 4; do
    if (( i % 2 )); then order="onefmt twin"; else order="twin onefmt"; fi
    for b in $order; do
        p="mb-twin-formats-$i-$b"
        bash check-idle "$p.before" &&
            taskset -c 8-15 "$b-bin/serenedb" bench-micro es_bulk --benchmark_filter='BulkScan/alternating/.*' --benchmark_min_time=0.27s --benchmark_out="$p.json" --benchmark_out_format=json &&
            bash check-idle "$p.after" > "$p.ok"
    done
done
python3 "$report/verify-results.py" "$PWD" hitbound equalcheck equalcheck1 equalcheck2 matrix short matrix1 short1 matrix2 short2 control serial idsa idsb
```
