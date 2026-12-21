# SereneDB ES performance handoff

Read **01-DESIGN-AND-PLAN.md** first for the customer workflow, PR sequence, acceptance conditions and performance decisions. Continue [draft #3951](https://github.com/serenedb/serenedb/pull/3951), branch `gnusi/es-doc-writes`, at `991ab0b352cb214a4dbd13b084ffe878e42111b8`. The latest commit adds only a test. All 303 ES driver tests and pre-commit passed. Production code is unchanged from the measurement pin `b1fa3db5d0762b0b02a22e4ece83e4c32ae3b834`.

The outstanding work is to measure larger batches, profile the concurrent regressions, and check intermediate vectors and hash tables. **None of the three experiments has a measured speedup yet.** Other builds occupied the original host. It accepted 28 of 126 large HTTP runs. Its idle queue is stopped. Start fresh on the next host.

Read the target checkout's AGENTS.md, CONTRIBUTING.md and applicable .claude/rules pages first. Work in a dedicated checkout. Preserve the user's unrelated branches. Keep changes small, iterative and separately measured. The user requires microbenchmarks, concurrent perf profiles, end-to-end comparisons, ample tests and no performance regressions. Push improvements for review, post results in the PR description, and leave merging to the maintainer. Keep dynamic JSON indexing separate. Never run timed tests alongside another build or test. Do not mix samples across hosts.

## Start here

Use an idle Linux benchmark machine, the repo toolchain, a C++20 compiler, Python 3, jq, curl, ss, top, taskset and Linux perf with user cycles and instructions available. The measurements used a Ryzen 9 9950X with 32 logical CPUs, Clang 23, eight local HTTP clients, default compaction and fresh databases. The microbenchmark uses CPUs 8-15. Set ES_CPUS to another eight available CPUs if necessary and disclose the change. Allow at least 22 GiB free for prebuilt runs, plus build space for native builds.

The [handoff branch](https://github.com/serenedb/serenedb/tree/gnusi/es-doc-writes-handoff/scripts/perf/es_handoff) contains the kit under `scripts/perf/es_handoff`. The unlisted gist is an alternative copy. For a fresh machine, run the following in a new directory. Use a full clone for the pinned history.

```bash
git clone --branch gnusi/es-doc-writes-handoff https://github.com/serenedb/serenedb.git source
export REPO="$PWD/source"
export KIT="$REPO/scripts/perf/es_handoff"
python3 "$KIT/reproduce.py" --snapshot
bash "$KIT/setup.sh" "$REPO" "$PWD/measure"
python3 -m venv measure/env
measure/env/bin/python -m pip install psycopg2-binary
```

If you already cloned the gist, set KIT to its absolute path and REPO to a full SereneDB clone containing the pinned commits. Run the same setup and venv commands. The offline snapshot command verifies all 112 HTTP records and reports incomplete large cases separately. See `02-VERIFICATION.md` for evidence, smoke tests and review commands.

Build **all eight binaries** from the pinned history. The supplied rebuild script creates its own detached worktree. Install the repo toolchain and ensure access to the submodules first. It uses the perf preset with frame pointers, STACK debug info and the default target architecture. An explicit SDB_ARCH setting changes the target for every build. The rebuild recipe was checked locally. It still needs a full run on the destination.

```bash
JOBS=8 bash "$KIT/rebuild.sh" "$REPO" "$PWD/measure" >rebuild.log 2>&1
```

If you have the original host's optional binary archive, see `04-OPTIONAL-TRANSFER.md` in the unlisted gist before building. Use one complete set of binaries for the entire comparison.

After the build finishes, use a persistent terminal. The preflight checks prerequisites and compiles the small HTTP load driver. The main command generates the inputs, waits for idle windows, filters interference, measures and writes the logs. Start with a new directory on a different host. On the same host an interrupted run resumes from completed JSON and .ok files.

```bash
cd measure
bash portable check
bash portable >run.log 2>&1
python3 summarize.py > summary.log
```

Inspect `quiet-large-mark.log`, `quiet-http-mark.log`, `quiet-all-mark.log`, `widephases.tsv`, `markphases.tsv`, `verified.log` and `summary.log`. If a timeout expires, inspect the logs and check that no earlier process is still measuring before resuming the same directory. The host checks intentionally pause for compilers, test processes, other active servers and unrelated CPU load. A quiet run should never overlap the ES compatibility suite. The preflight passed locally and the summary reproduced the seven small-batch medians.

## Builds and experiments

| Name | Source and purpose |
|---|---|
| preid | 78d30655aacfe249fb9ace2d514deb7dd530beb8 before the per-worker ID generator change |
| before | 72ef38975f876a83b56b270e5258eaf26b972283 after that change |
| ref | Same production code as before, with the current es_bulk microbench fixture |
| mark | #3951 production pin b1fa3db5d0. The supplied binary reports 986471dd06-dirty because the final noinline change was built before committing |
| worker | mark plus worker.patch. Remove the ID counter reset at each 256 KiB chunk boundary |
| request | mark plus request-only.patch. Share a 3-byte prefix for this scan, keep 12 random bytes per ID. Check the eager initialization cost on explicit keys |
| pending | mark plus pending.patch. Reuse the pending ID set and visit typed returned IDs directly. Drop failed fast-path response buffers before retry. Apply returned-test.patch only on the measurement pin. The review head already contains this test |
| returns | Same production code as pending plus a temporary microbench from returned.h and register-bench.diff |

Worker and request are alternatives. Test them independently of pending. The typed results must keep the original ID storage valid. Pending removes two secondary hash sets and ColumnTexts copies. It also starts tracking generated IDs in the grouped fallback and constructs an empty set for single documents. Check those costs. The original common successful insert path already used per-chunk reply vectors and does not go through the grouped sets. Inspect vector growth on mixed and delete-heavy inputs, plus the 32-ID list binding crossover, before broadening the change. The per-request prefix may help with overlapping unique-key ranges. That is a hypothesis, not a result.

## Measurements to finish

1. The large HTTP matrix compares preid, before and mark with six matched blocks per workload, one per possible build order. For generated IDs each block sends 16 requests of 32, 64 or 96 MiB. For explicit IDs the same 4,096,000 documents are split into batches of 32,000, 64,000, 256,000 and a spaced 64,000 with CRLF. Each run checks HTTP 200, errors false, response length and final row count. The wall clock starts at the first request and ends at the last complete response. Report the median of the six within-block percentage changes, faster pairs, range and pooled p99. With 96 observations the pooled p99 in reproduce.py is the slowest request.
2. Concurrent perf record compares before, mark, worker and request at 32 and 96 MiB. The columns in widephases.tsv are file, samples during HTTP, duplicate checks, ES scan, handler, in-memory merge and grouped fallback. Consult the corresponding .report files for inclusive call stacks. Compare absolute cycles per document as well as sample shares. The main paired HTTP timings use perf stat. Keep profile timings separate.
3. The returned-ID microbench compares copying against consuming returned IDs with 1, 32, 500 and 2,048 IDs on one and eight threads. Strides 0, 1 and 2 mean none, all and half returned. The HTTP comparison uses six alternating mark/pending pairs with 64 requests of 500 documents per case for all-present, mixed, missing deletes and half replacements. Check the final counts and server instructions per document. The microbench models grouping and matching, not the whole server.
4. The other phases run the smaller HTTP matrix and profiles plus four alternating pairs of BulkScan and BulkSource microbenchmarks and a BulkMetadata pass. For any promising candidate, also compare its actual HTTP performance in fresh matched pairs against mark. Use the same harness with its own results directory and filenames. Check small batches, explicit IDs, mixed generated traffic, conflicts and deletes. Confirm production changes on the relevant repo bench suite against the merge base before calling them faster than main. Avoid choosing just the winners.
5. Tests before a push include ES Python driver, concurrent ES and OTLP ingestion, ES SQL write_path tests, the affected microbenchmarks, and `pre-commit run --files <changed files>`. Use the repo runner and timeouts. Review the current remote head and outstanding PR comments before editing. The repo currently has other draft PRs for later API work.

After the original matrix, use `bash portable candidate worker` or `bash portable candidate request` in the same directory for six alternating mark-to-candidate pairs on the seven small and seven large workloads. Pick the candidate based on the profile. For an integrated build, place its server at `combined-bin/serened` and run `bash portable candidate combined`. These optional runs use separate result directories. They require the original matrix's prepared inputs.

## Existing evidence

The original 84 clean HTTP measurements are in markconcurrent.csv. For ref to mark the median paired throughput changes were +2.31% for 500 explicit IDs, -1.71% for 500 spaced explicit IDs, +3.08% for 500 generated, +0.31% for 16,000 explicit, -0.63% at 2.7 MiB, +2.91% at 8 MiB and +1.13% at 19 MiB. The spaced and 2.7 MiB cases each won only two of six pairs. In a separate fixed-iteration 8 MiB BulkSource profile with eight clients, scan time changed by -1.9% generated, -4.1% explicit and -33.6% spaced. Details including p99 are in #3951.

The partial largeclients.csv contains only 28 clean runs. The first before-to-mark generated pairs gave -23.29%, +19.34% and -13.36% at 32, 64 and 96 MiB. These are individual samples. At 32 MiB user instructions per document rose from 65,668 to 76,472, and segments at the end from 67 to 84. The end-to-end gap was about 902 ms. Do not attribute this to compaction, the scan, or the generator without profiles. At 256,000 explicit IDs the first two pairs were +4.41% and -9.41%.

The production pin passed 302 ES HTTP tests, six ES SQL runs, concurrent ingestion, 52 OTLP tests, four JSON SQL runs and pre-commit. The test-only commit raised the HTTP count to 303, all passing. Five targeted tests passed separately on worker and request. Twelve focused HTTP tests passed on pending, including generated IDs, long escaped keys, conflicts and repeated deletes. Its strengthened readback test also passed. The experiments still need the full review matrix.

## Compatibility work already pushed

[Draft #4025](https://github.com/serenedb/serenedb/pull/4025) is a separate test-only PR at 3e008495ba52d2c7c26381f00a338c0857053fad. It runs the same cases against fresh SereneDB and real authenticated Elasticsearch 9.6.0. Use its own checkout and `scripts/ci/test.py --build-dir BUILD --suite es-regress` with Docker and the Python driver dependencies. Read tests/es_regress/README.md. Never record the candidate as baseline just to turn it green.

The reference passed all 28 cases, 108 steps. The d90d3a2d98-dirty #3950 binary, with the ES code of main at 9d7c5831c3, matched 29 steps strictly and 35 functionally. #3951 matched 37 strictly and 47 functionally. The baseline check on #3951 correctly failed with 33 changed differences and eight fixed steps. Its 19 feeder steps all matched functionally and 13 strictly. Version and refresh metadata still differ. Three dynamic_templates writes changed from silently accepted to HTTP 400. Automatic index creation and dynamic JSON remain separate gaps. Both builds stored five documents Elasticsearch rejected for invalid refresh, timeout, wait_for_active_shards, a missing pipeline and require_data_stream on a regular index. The latest harness passed 52 tests and GitHub pre-commit.

Use [Elastic's pinned API spec](https://github.com/elastic/elasticsearch-specification/tree/77dcdc72e12598512cc23603abdd2b26259b9076) for routes and parameter inventory and [OpenSearch's bulk scenarios](https://github.com/opensearch-project/opensearch-api-specification/blob/99746bb7a192b7e96b1dbf988eb745d7cb5cb419/tests/default/_core/bulk.yaml) for additional test ideas. Keep real ES as the reference. All 32 HTTP 200 Elasticsearch replies in the original comparison failed generic validation with the generated OpenAPI 3.0.3 schema and openapi-schema-validator 0.9.0. A normal string ID matches both alternatives of oneOf. The route inventory, live probes and 216 comparison records are included here.

This snapshot is dated 2026-12-21 CET. It contains no session history, login credentials, compiled servers or raw perf recordings. The branch and the build recipe are sufficient for an independent run.
