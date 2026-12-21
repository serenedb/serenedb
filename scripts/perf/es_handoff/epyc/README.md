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
* The CSV named after each series contains every accepted run. The larger galloptuned and reservation series use three files apiece. Each file covers two blocks starting at the number in its suffix. Latencies are in nanoseconds. The wall interval runs from the first request start to the last complete response. Pooled p99 uses the zero-based index floor(0.99 n) in the sorted request times. For 96 requests that is the maximum.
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

## SQL access to the mixed-bulk parser

`actions` is the SQL table function and shared grouping change on top of `worker`. The table function returns action metadata without writing documents. The HTTP comparison uses exactly the same request files for both builds. HTTP uses the group iterator directly. It does not execute a second query or construct the SQL preview rows.

The `actionsvsworker` series covers all 22 earlier workloads and a repeated-ID workload, `cycle`. Each cycle request indexes 256 distinct IDs, deletes those same 256 IDs, then creates all 256 again. The final row count must be one third of the action count. The `actionsvsworkerprofile` records in `profiles.csv` are independent captures.

`actionscontrols` repeats the 1,024-request small inputs and adds 16 requests with 19 MiB each of explicit IDs with spacing and CRLF. Each request joins two of the 64,000-ID inputs and ends at the first complete document past 19 MiB. `actionsgroups` runs each grouped workload for 512 requests and the mixed 16,000-ID input for 120 requests. These longer series use disjoint ID ranges and keep the original proportions of existing IDs. They include connection startup.

The `actions` rows of `micro.csv` cover four alternating pairs of BulkMetadata and BulkSource. `actions-fixed.csv` measures the spaced 19 MiB source on eight threads and the generated metadata cases on one thread. In each series both builds run the same number of iterations. The order is worker, actions, actions, worker twice. Hardware counters include process startup.

### Where the extra time went

The initial SQL change lost 7.56% on repeated IDs and 2.90% on a delete plus 499 generated IDs in the long runs. In a separate repeated-ID capture, `memcmp` accounted for 11.40% of samples directly and `PieceTermReader::LowerBound` accounted for 7.40%. The generated case spent 48.84% in `PieceTermReader::Lookup` including callees. Sample shares alone cannot establish that the SQL change caused these costs. Both paths were also hot in the baseline.

The first lookup change alone recovered 7.47% over worker on the repeated-ID workload, with five wins in six pairs. The next change used the same batch generator for grouped writes as for the successful parallel scan. On the delete plus generated case, the two worker profiles attributed about 11,012 and 11,152 cycles per document to key checks. The corresponding `grouped` profiles gave 1,160 and 1,145. All six throughput pairs improved, with a median gain of 85.44%.

The `slots` build reduced allocation and hashing. Its missing-only delete throughput improved 2.61% over worker in the longer series. All six pairs improved for each of the three delete workloads. The 19 MiB spaced scan went from 2.04% more time in `grouped` to 1.40% less time in `slots` in fixed pairs against worker. On 1,024 requests of 500 generated IDs, throughput still fell 2.40%.

The `near` build assigned adjacent prefixes to successive bulk generators. It gained 5.46% for 500 automatic IDs and lost 4.29% on alternating explicit and generated IDs at 16,000 per request, with 8.95% more instructions. The two profiles of the mixed case attributed 1,825 and 1,742 cycles per document to key checks in worker, then 2,054 and 1,938 in near. The scan moved from 967 and 1,013 to 1,013 and 1,004. Neither profile found grouped fallback. This led to the separate one-chunk experiment. Its `mix500` control changes every other action of the 1,024-request explicit workload to use a generated ID.

The single-chunk variant still lost 15.81% with 500 mixed IDs. Both counter variants were discarded. The `seek` build starts at `slots` and keeps its worker-local random prefixes. When checking a sorted list of keys against existing terms, it can skip a whole run of keys between dictionary entries. It checks row masks on each match.

The `seekrandom` series exercises interleaved keys. It uses 512 requests of 500 documents and replaces the automatic IDs with independently sampled 20-character URL-safe IDs. The input generator uses a fixed seed so both servers receive identical values. `seekrepeat1` and `seekrepeat2` add two independent six-pair repetitions of the long generated and explicit insert workloads and the missing delete workload. The insert cases were close and two candidate runs of missing deletes had 33-38 ms total scheduler wait. All three series count when assessing performance.

In `seek` the repeated ID sequence gained 11.69% and a delete plus 499 generated IDs gained 93.87%, both with six wins. On 500 alternating explicit and generated IDs throughput gained 38.34%. Across all 18 pairs the explicit, automatic and missing-delete medians were +0.75%, +2.03% and +0.26%. Independently random explicit IDs lost 10.17%. The repeat in `seekinterleaved` also lost 3.74%, with one win out of six. The same test with four times as many requests gained 7.09%.

The `interleaved` series uses identical first 512 requests for both lengths. The longer case has 2,048 requests and 1,024,000 distinct keys. It continues the same random sequence. In both of the 512-request profiles, `FirstMatchSorted` took 7.70% of the samples directly. The `step` build checks the next incoming key before searching the remaining input. Its self time was 6.38% and 5.94% in the two profiles. Throughput fell 3.68% and 4.80% against worker on the shorter and longer random inputs respectively. Fewer instructions did not make these requests faster. The next experiment also searches forward from the last position in the piece dictionary.

In `gallopinterleaved` the 512-request case improved 6.28% in six wins. The two captures estimated 22,672 and 19,484 duplicate-check cycles per action in worker and 12,699 and 14,051 in gallop. In the 2,048-request case the median was +0.16%, three wins. User cycles per action rose 2.17% and 1.52% in the two timing series. These counters and the separate perf samples cover different runs. Pooled p99 was also higher at both lengths.

Each `longprofile` and `interleavedprofile` series has two independent captures per build and shape in opposite orders. In `profiles.csv`, `block` identifies the capture. The cycles per document are estimates from the sample periods inside the HTTP interval. The `symbols.csv` rows show percentages from the separate perf report on the server worker threads, with its 0.2% display threshold. Inclusive percentages overlap. Missing rows can be below the threshold or inlined. The first captures cover repeated IDs, generated IDs with a delete and all-present deletes. Later runs also cover the small generated input, spaced 19 MiB input and missing deletes. The two counter experiments and the sorted key experiments also cover mixed IDs at 16,000 per request. Chunk, seek and gallop include 500 mixed IDs.

`gallopvsworker` compares the [final SQL and storage changes](https://github.com/serenedb/serenedb/commit/91ade3ec8a9942e4e5294ded1fd479710f0c82db) with fe855fe1. In `gallopgroups` the 512-request repeated-ID test gained 12.74% and a delete plus 499 automatic IDs gained 94.42%. Both won six out of six pairs. Cycles per action fell 13.47% and 49.06%, and instructions fell 31.25% and 50.65%, respectively.

Across all 12 pairs from `gallopinterleaved` and `galloprandom` at 512 requests, the median gain was 19.49%. All pairs improved. Pooled p99 was about 7.17 ms for both builds. Combining the original long tests with `galloprepeat1` and `galloprepeat2` gave 18 pairs for each of the other close cases. Explicit inserts gained 2.65% (15 wins), generated inserts gained 3.38% (16 wins) and missing deletes changed by +0.28% (nine wins). The verifier recomputes these medians from individual pairs.

`galloptuned` includes the earlier worker ID change and compares directly against b1fa3db5d0. It uses the long grouped, small and random inputs and 16 requests per case for 19 MiB, 96 MiB and 256k explicit IDs. The 19 and 96 MiB requests use automatic IDs. All 16 throughput medians were positive with 86 wins in 96 pairs. At 96 MiB throughput was 7.03 times as high and pooled p99 fell from 11.95 to 1.57 seconds. This comparison spans both changes. Against worker alone the median was -3.21% at 96 MiB, with two wins from six.

The eight-thread scan with 64 KiB of spaced explicit IDs took 2.94% longer across four adaptive pairs. The follow-up in `gallop-review.csv` fixes the iteration counts for that shape, 64 KiB explicit, 8 MiB spaced and 19 MiB mixed metadata. In `gallopgeneratedprofile` two independent profiles per build use default compaction. The separate `gallopno_compaction` timing series changes only the test table's compaction interval to zero. It covers generated IDs at 8, 19 and 96 MiB. Keep this control separate from the main comparison.

In the 96 MiB profiles, the estimated scan costs per document went from 1,041 and 1,031 cycles to 1,041 and 1,062 cycles. Key checks went from 4,962 and 4,337 cycles to 5,190 and 5,833. The final segment counts were 113 and 92 for worker and 120 and 145 for gallop. No samples hit grouped fallback. With compaction off the paired medians were +0.13%, -0.74% and +1.62% in order of increasing size. This control does not explain the original throughput differences.

The `reservation` series isolates reply capacity on successful bulk inserts. It compares worker, gallop and lean with all six possible orders for each input. The first six cases use the usual large and small generated bodies. The four others use 1,024 requests of 500 documents each. Lean removes the first-row reply capacity estimate from gallop. No other code changes in this comparison.

Removing preallocation gained 3.13% at 96 MiB and 1.56% on spaced input. It cost 1.41% on the explicit feeder with no wins. It lost five of six pairs on each of 2.7 MiB, 8 MiB and mixed IDs. Lean's 64 KiB fixed scans on eight threads took 0.93% more time on explicit IDs and 0.25% more on spaced IDs than worker. The same cases in gallop took 2.05% and 1.00% more time respectively. Across both default-compaction comparisons with worker, gallop lost 2.79% with two wins in 12 pairs at 96 MiB.

The separate SQL differential test checked integer, text and composite keys at nine batch sizes from 2 through 2,049. It compares success, duplicate key error details and row retention after rollback, with deleted keys before and after flushing. All 216 cases agreed. Run it outside any timing window.

```bash
PYTHONPATH="$PWD/scripts/perf" ES_LOCAL_BASIC=$(printf 'postgres:' | base64) timeout 42 env/bin/python3 "$extra/check-sorted.py" worker gallop
```

### Repeating the SQL experiments

Use the prepared directory from the previous section. Starting at `fe855fe1`, apply the first four patches in order with `git apply`. Build the server after each step with the worker settings and save it under each name, for example `actions-bin/serened`. The two independent experiments that follow both start from `slots`. Apply `near` followed by `chunk` on one copy and `seek`, `step` and `gallop` on the other. The intermediate builds omit the final tests. The near and seek patches also fix the example marker for embedded docs.

| Build | Increment |
|---|---|
| [actions](actions.diff) | SQL function and the grouping code shared with HTTP |
| [bounds](bounds.diff) | Check batch terms against the piece's range and check the next term after a hit |
| [grouped](grouped.diff) | Generate grouped IDs in batches, copying each ID to request storage |
| [slots](slots.diff) | Reserve space for results and explicit IDs, skip matching an empty delete result |
| [near](near.diff) | Allocate adjacent 24-bit prefixes to successive bulk generators, with fresh 96-bit random suffixes |
| [chunk](chunk.diff) | Apply that policy only to requests fitting in one 256 KiB chunk |
| [seek](seek.diff) | Starting from slots, skip sorted input keys inside dictionary gaps |
| [step](step.diff) | Check the next input key first |
| [gallop](gallop.diff) | Narrow forward seeks from the previous dictionary entry |
| [lean](lean.diff) | Remove reply preallocation from gallop |

The scripts use CPUs 8-15 for the scan benchmarks. Run them on a quiet host with CPUs 8-23 available and at least 24 GiB free in shared memory. The timer checks host load before and after each HTTP run. For our reserved CPU range the check also reads the active cpuset partition. Omitting `ES_PARTITION` uses the full-host check.

```bash
cp "$extra"/{compare-actions,control-actions,fixed-actions,check-idle,export.py,results.py,target-groups,long-profile,random-keys,compare-tuned,generated,compare-reserve} .
cp "$extra"/{actions,control,groupcontrol,target-groups,long-profile,verify-keys,interleaved,tuned,generated,reservation}.py harness/
git apply "$extra/sql-series.diff"
taskset -c 8-23 bash compare-actions actions
taskset -c 8-23 bash control-actions actions
taskset -c 8-23 bash long-profile actions
taskset -c 8-23 bash target-groups bounds cycle present missing partial
for tag in grouped slots near chunk seek; do
    taskset -c 8-23 bash control-actions "$tag"
    taskset -c 8-23 bash long-profile "$tag"
done
taskset -c 8-23 bash compare-actions seek worker keys
for tag in seek step gallop; do
    taskset -c 8-23 bash random-keys "$tag"
done
taskset -c 8-23 bash control-actions step
taskset -c 8-23 bash control-actions gallop
taskset -c 8-23 bash long-profile gallop
taskset -c 8-23 bash compare-actions gallop
taskset -c 8-23 bash compare-tuned gallop
taskset -c 8-23 bash fixed-actions gallop review
taskset -c 8-23 bash generated gallop 8m 19m 96m
taskset -c 8-23 bash compare-reserve
taskset -c 8-23 bash fixed-actions lean review
env/bin/python3 export.py
cp "$extra/verify.py" report/
env/bin/python3 report/verify.py
```
