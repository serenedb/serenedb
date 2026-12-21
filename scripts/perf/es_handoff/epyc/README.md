# Concurrent Elasticsearch writes on EPYC

These are separate measurements for serenedb/serenedb#3951. Run `python3 verify.py` here to check the HTTP table offline. The original host's results in the parent directory are independent.

## What changed

The original PR regenerated the leading three bytes of an automatic ID at every 256 KiB chunk boundary. This spread keys across most of the dictionary in many segments. The worker variant keeps the prefix for the life of a local scan, continues filling each 16-ID batch and draws a fresh 12-byte suffix per ID. The request variant chooses one prefix up front, including on requests that only supply explicit IDs.

At 96 MiB, the original PR spent 80.53% of concurrent user-cycle samples in duplicate checks. The estimate fell from 26,446 to 5,690 cycles per document with the worker change. The ES scan fell from 1,417 to 1,266. The request prototype used 5,586 and 1,374 respectively. No samples hit grouped fallback on these inserts. Each of these profiles is a single capture.

The combined build also moves the first action's index lookup and the native insert and delete statement builders into the ES connector. It uses the same prepared statement cache and the same `es_bulk_source` input buffer. It adds no SQL round trip. Comparing combined against worker isolates this change.

## What the measurements support

The [worker change](https://github.com/serenedb/serenedb/commit/fe855fe12caf9911c02efc83751b4f07129a4633) won all six pairs against mark at each generated batch size from 2.7 through 96 MiB. The paired median throughput gains were 31.80%, 70.54%, 201.87%, 387.23%, 487.05% and 595.28%, in increasing size order. Pooled p99 at 96 MiB fell from 12,070 to 1,693 ms.

At 256,000 explicit IDs, worker won two of six pairs with a median change of -3.03%, from -9.95% to +18.06%. Median cycles and instructions per document fell by 1.86% and 1.22%. The slower side ended with more segments in each pair. With table compaction disabled, the median change was +2.47%, from -9.30% to +14.40%. The cause remains open. On the longer 500-document runs worker gained 1.50% on explicit IDs and lost 0.73% on spaced and 2.26% on generated IDs.

The [C++ helper experiment](plans.diff) won one out of six pairs against worker on each of 16,000 mixed IDs and 19 MiB generated. Median throughput fell 2.67% and 2.99% respectively. The mixed workload used 5.71% more instructions per document. The single concurrent profile had 23 estimated prepare cycles per document on both builds and zero grouped fallback samples. It does not show that the extra function calls caused the difference. The patch stays separate from the product change.

## Reading the results

* `http.csv` has the median paired throughput change in percent, number of wins, smallest and largest paired changes, and median paired changes in cycles and instructions per document. The two sides also show request count, pooled p99, median documents per second and wall time, end segment count, aggregate server scheduler wait and CPU milliseconds, minimum and maximum idle readings and median user cycles and instructions per document. Pairing uses each block's wall times. The ratio of separate medians can differ.
* The CSV named after each series contains every accepted run. Latencies are in nanoseconds. The wall interval runs from the first request start to the last complete response. Pooled p99 uses the zero-based index floor(0.99 n) in the sorted request times. For 96 requests that is the maximum.
* `profiles.csv` partitions samples inside that interval, one capture per build and shape. Each phase has a percentage and an estimate of user cycles per document from sample periods. `fallback` counts samples with the grouped path in the stack. The phase estimates and the HTTP counters come from different runs. `micro.csv` reports elapsed time, so a negative percentage is faster. A single sample gives no variance estimate. Returned-ID stride 0 means no matches, 1 means all, 2 means half.
* `ranges.csv` and `vectors.csv` come from separate instrumented binaries on CPUs 8-15. Range counts cover the `KeyProbe` checks in `FindDuplicateIn`. A document can be checked more than once. A key inside a segment's min/max range can still be absent. At 32 MiB, in-range key and segment pairs per input document fell from 44.07 to 1.05. At 96 MiB they fell from 82.16 to 6.18. Even though the worker run considered more segments, far fewer needed a dictionary search. Both variants allocated the same reply capacity, 1.13 and 1.14 slots per document respectively.
* For 5,003 deletes the grouped parser ended with 10,004 72-byte action slots, 8,192 delete pointers and a set capacity of 8,191. For one delete followed by 5,002 automatic IDs it stored just one key. The pending prototype would also hash the generated IDs. A 5,003-item replacement retained 204,800 bytes of fast-path reply capacity during retry. The ordinary successful insert skips these grouped structures.

## Method

One AMD EPYC 9R45 VM, 32 logical CPUs, Clang 23, perf preset, native target, full debug info and frame pointers. All binaries used the same build configuration. One unused-function warning in CRoaring's architecture detection file was nonfatal on the native target. Eight local clients used persistent HTTP connections, default compaction and a fresh database for every run. Results from other machines and partial CPU placements are excluded.

The initial large comparison, pending HTTP series and wide concurrent profiles used CPUs 0-31. The small comparison and subsequent HTTP experiments used a temporary exclusive cpuset on CPUs 8-23, with the original 32 database threads setting. The isolated small comparison started over from block zero. Idle checks before and after each HTTP run required at least 95% host idle. The first three complete small blocks and initial large series used the original perf stat startup delay. A stale counter file during a failed retry led to discarding the affected run. Subsequent runs wait for an enable acknowledgement and require fresh counters. Both arms of each small block used the same procedure. The scan microbenchmarks ran on CPUs 8-15.

The initial names and pins are in [the kit](../00-START-HERE.md). `before` is 72ef38975f, `ref` has its production code and the current fixture, `mark` is b1fa3db5d0, and `mergebase` is bb760544418769fc75c3dfc49a8f7eb30fee1f7e. The worker series includes all six permutations of before, mark and worker per case. Inserting combined into those blocks gives three runs in each order for every pair. The generated inputs use 128 requests of 500 documents, 64 of about 2.7 MiB, 24 of 8 MiB or 16 at each larger size. The explicit workloads use 128 requests of 500 documents, 64 of 16,000 or a total of 4,096,000 at 32,000, 64,000 and 256,000 per request. Spaced variants add whitespace and CRLF.

Grouped workloads use 64 requests of 500 documents, with all, half or none of the delete IDs present, or half the index IDs already present. The additional cases use 24 requests of 16,000 alternating explicit and generated IDs, 64 requests of one missing delete plus 499 generated IDs, 64 requests of 500 creates with half the keys present, and 512 single inserts. Each series checks response framing, the expected HTTP status and bulk error flag where applicable, plus final SQL counts.

The longer series uses 1,024 requests per run for each of the three 500-document shapes. The first eight requests on the initial spaced reference run all waited over 28 ms for their response headers. The server reported 1 or 2 ms of processing for each. The original measurements include those requests. The longer series gives the first requests less weight and may create more segments.

The generated-ID `BulkSource` microbenchmark at 19 MiB on eight threads took 3.02% longer in the four adaptive pairs. A separate fixed-iteration run in mark, worker, worker, mark order used 64 iterations per thread. The two worker runs together took 0.43% longer and used 0.46% more cycles and 0.003% fewer instructions than the two mark runs. At 8 MiB on one thread the corresponding changes were -0.27%, -0.23% and -0.008%. At 64 KiB on one thread they were +2.49%, +2.29% and +0.14%. A 64 KiB input fits in one chunk. These scan-only cases never do the storage probes. The HTTP comparison includes them.

`fixed.csv` records Google Benchmark time per iteration and perf stat user cycles and instructions for the whole process, including startup. The run used `taskset -c 8-15` and `bench-micro es_bulk`, with the exact `BulkSource/generated/KiB:SIZE/real_time/threads:THREADS$` filter for each row and `--benchmark_min_time=Nx`, where N is the iteration count divided by thread count. Each series starts a fresh process. The fixed runs are independent of the four adaptive pairs.

## Repeating the experiments

Follow the parent kit's setup in a fresh directory. Set `SDB_ARCH=native` and choose FULL debug info on the rebuild command to reproduce these settings. In the same worktree and with the same build configuration, make `combined-bin` from the mark pin with both `../worker.patch` and `plans.diff` applied. Build `mergebase-bin` from the merge base. For the separate diagnostic run make `mark-count-bin` from mark and `worker-count-bin` from worker, each with `diagnose.diff` applied. Each directory needs its own `serenedb` binary and `serened` symlink.

Run the parent kit's preflight and original matrix before extending the work directory. On this host the large phase ran separately before the CPU reservation. Keep CPU placement fixed for both sides of any new comparison. Use the same clean host for all runs. The following commands assume the prepared directory, the kit's venv, and an absolute path in `KIT`.

```bash
set -eu
extra="$KIT/epyc"
cp "$extra"/{supplement,counts.py,results.py,export.py} .
cp "$extra"/{edge,focus,inserts,longer,segments}.py harness/
cp harness/wire.cpp harness/wire-edge.cpp
git apply "$extra/series.diff"
c++ -std=c++20 -O3 -pthread harness/wire-edge.cpp -o harness/wire-edge
bash portable scan-profile
bash portable candidate worker
bash supplement micro worker
bash supplement micro combined
bash supplement edge worker
bash supplement grouped worker
bash supplement binding mark
bash supplement deletes pending
bash supplement edge pending
bash supplement inserts pending
bash supplement focus worker
export FINAL_BUILD=worker
echo "$FINAL_BUILD" > final-build
bash supplement candidate mergebase
env/bin/python3 export.py
PYTHONPATH="$PWD/scripts/perf" ES_LOCAL_BASIC=$(printf 'postgres:' | base64) timeout 310 env/bin/python3 counts.py
```

The focus phase also runs the longer series and a separate 256,000-ID comparison with `compaction_interval = 0` on the test table. The `nocompact` rows are a diagnostic control. Keep them separate from the default-compaction timings. The two count builds add a traversal of segment ranges. Exclude both count builds from timings.
