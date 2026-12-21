# Elasticsearch response formatting

The two builds are [the switch version](https://github.com/serenedb/serenedb/commit/55b118621dedece844903c282b3109efc3b43b89) and [the final naming change](https://github.com/serenedb/serenedb/commit/a3662d8f7a8a10c6d462ad3d6e87f84866dc6d04). Both use a native Clang 23 perf build on the same AMD EPYC 9R45 host. The server measurements use unmodified binaries. The microbenchmark adds a driver to the existing ES benchmark on each build.

## CPU time per item

| Case | Switch, ns | Final, ns | Paired time change | Faster pairs |
|---|---:|---:|---:|---:|
| Action only | 1.135 | 0.496 | -56.33% | 6/6 |
| Result only | 0.336 | 0.495 | +47.15% | 0/6 |
| Both names | 1.140 | 0.909 | -20.25% | 6/6 |
| Format 500 successful deletes | 21.569 | 19.418 | -9.87% | 6/6 |
| Format 500 mixed results | 23.704 | 21.028 | -11.26% | 6/6 |

The [raw timings](timings.csv) report CPU and elapsed nanoseconds per batch of 500 items. Each row above gives medians across six ordered pairs. Running the lookups together lets the compiler overlap independent work, so their times do not add. The result-only lookup takes 0.159 ns more. The HTTP success path reuses the result JSON. The SQL action and result columns use both names.

The formatter exercises the successful path of the actual per-item loop and its JSON builder, including IDs and status codes. Each mixed batch repeats an index, a create, a replacement, a delete and a missing delete. It resets the buffer at the 64 KiB boundary. It omits network writes, request headers and the surrounding bulk envelope. Google Benchmark runs on CPU 8 and measures steady state after warmup. The [separate HTTP measurements](enumnames-pairs.csv) cover the full request, eight clients, all latencies including the first request, default compaction and a fresh server and database per run. See [the workload definitions](../bulk-functions/README.md).

## Checking and reproducing the results

Run `python3 verify-results.py` here to check the timings and 96 HTTP runs.

1. Follow the [EPYC setup](../README.md#repeating-the-sql-experiments). Reserve CPUs 8-23 on an idle host. Save the unmodified server binaries under `rawkey-bin` and `jsonmagic-bin` in the measurement directory.
2. In each build tree, run `python3 "$report/append-names.py" "$PWD" > /tmp/response-bench.cpp`. Copy the output to `tests/bench/micro/es_bulk.cpp` in a disposable checkout, build again and save the binaries under `oldnames-bin` and `jsonnames-bin`. Set `report` to this directory and `KIT` to the root of `scripts/perf/es_handoff`.
3. Run the following in the measurement directory. Use a disposable copy of the report directory for a new export.

```bash
for i in 1 2 3 4 5 6; do
    if (( i % 2 )); then order="oldnames jsonnames"; else order="jsonnames oldnames"; fi
    for b in $order; do
        p="mb-jsonnames-names-$i-$b"
        bash check-idle "$p.before" &&
            taskset -c 8 "$b-bin/serenedb" bench-micro es_bulk \
                --benchmark_filter='BulkResponse.*' --benchmark_min_time=0.24s \
                --benchmark_out="$p.json" --benchmark_out_format=json &&
            bash check-idle "$p.after" >"$p.ok"
    done
done
cp "$KIT/epyc/sql-writes/apply-perf" "$KIT/epyc/results.py" .
cp "$KIT/epyc/sql-writes/apply-writes.py" harness/
taskset -c 8-23 bash apply-perf jsonmagic enumnames
python3 "$report/verify-results.py" "$PWD" jsonnames jsonmagic
```
