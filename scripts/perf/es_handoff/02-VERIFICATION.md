# Verify the handoff and a candidate

## Read the evidence offline

From this directory, run `python3 reproduce.py --snapshot`. It checks the original timing windows, eight clients, IDs of completed requests, counters, pairing and run order. It reports pooled p99 and the seven complete medians. Leave the incomplete large batches out of aggregate claims.

| File | Contents |
|---|---|
| `markconcurrent.jsonl`, `largeclients.jsonl` | 84 small and 28 large accepted runs. Each request is an array of request number, client number, begin and end in monotonic nanoseconds. The CSVs are one row per run. |
| `paired-http.json` | Earlier calculations for the small HTTP matrix. Use the per-request records to verify p99. |
| `scan-profiles.json` | Six 8 MiB BulkSource profile measurements, three shapes on two binaries. These were fixed iteration counts under perf record. |
| `firstsix.tsv` | Six HTTP profiles. Columns are filename, total samples, unique key checks, ES scan, handler, in-memory merge and grouped fallback. Two 2.7 MiB captures remain outstanding. |
| `spec-final.json`, `spec-pr3951.json` | The 108 baseline and 108 PR records from #4025. Each key is the case, section and step. Each value contains the reference and candidate responses, verdict, assertions and metadata. |
| `03-SPEC-CHECK.md`, `routes.csv`, `comparison.json`, `output.json`, `sources.sha256` | Route inventory, 13 paired probes, earlier generic schema failures and upstream checksums. The spec cases have since been incorporated into #4025. |

Inspect specific discrepancies with jq. The output files contain synthetic data. Each saved timing row has a block number for the paired comparison. Do not copy these files into a new run's harness directory.

```bash
jq 'to_entries[] | select(.value.verdict == "CHANGED") | [.key, .value.api]' spec-pr3951.json
jq '."feeder.4.4"' spec-pr3951.json
jq '[.[] | .verdict] | group_by(.) | map([.[0],length])' spec-final.json
```

## Verify a build

The `portable check` step starts isolated local instances of the measured PR build and the pending-ID prototype. Each gets nine sequential requests on one socket, including missing deletes, 2,049 keys, replacements and a mixed write. It checks final SQL readback. The original socket driver aborted on a correct chunked response to a missing delete. Use the supplied driver for both arms of every fresh comparison.

Work outside the timing window. From the parent of `measure`, create a clean review checkout and compare its head with `991ab0b352`. A changed production tree needs fresh baseline measurements.

```bash
git -C "$REPO" fetch origin gnusi/es-doc-writes gnusi/es-regress
git -C "$REPO" worktree add --detach "$PWD/review" origin/gnusi/es-doc-writes
git -C "$REPO" worktree add --detach "$PWD/regress" origin/gnusi/es-regress
git -C review diff --stat 991ab0b352 HEAD
```

Apply one candidate to the disposable review worktree with `git -C review apply --check "$KIT/pending.patch"` followed by the same command without `--check`. Substitute `worker.patch` or `request-only.patch` for alternative experiments. The review branch already includes `returned-test.patch`. Do not apply it twice. Keep the temporary returned-ID benchmark out of production changes.

The original uncommitted build checkout corresponded to `request-only.patch` plus an earlier version of the mixed-action regression test. To reproduce it with the stronger test on a fresh checkout of `991ab0b352`, apply only `request-only.patch`. Leaving the alternatives as patches lets you compare each with precisely the same production tree.

Build the candidate following CONTRIBUTING.md. These commands assume an initialized checkout with a build at `review/build_perf`, the driver dependencies and Docker. Run the runner from the checkout whose tests you need. The compatibility checkout supplies the test harness and uses the candidate's actual binary.

```bash
set -e
BUILD="$PWD/review/build_perf"
(
  cd review
  timeout 180 scripts/ci/test.py --build-dir "$BUILD" \
    --test 'drivers:python:test_es_api' \
    --test 'drivers:python:test_http_concurrent_ingest' \
    --test 'sqllogic:*:sdb/pg/es/*.test' >../review-tests.log 2>&1
)
(
  cd regress
  timeout 300 scripts/ci/test.py --build-dir "$BUILD" --suite es-regress >../compatibility.log 2>&1
)
```

Review `regress/out/test/es-regress/summary.txt` and the individual JSON records. The candidate already differs from the original baseline. Review the exact changes against `spec-pr3951.json` and the live reference. Keep the comparison output before the next run. Do not pass `--override` to silence a discrepancy. Add the SQL key range tests if touching storage, and the OTLP and JSON tests if touching shared writers.

## Profile and publish

From `measure`, use `bash portable scan-profile` for the six fixed-iteration profiles. Inspect a capture with `perf report --stdio --no-inline --children -i perf-spaced-mark.data`. Use `bash portable candidate worker` or `bash portable candidate request` for the larger matched comparison after the original matrix. All of these require an otherwise idle machine. Use separate working directories when changing code or configuration. Keep each binary in place until the reports have been generated.

Two extra probes are available in the prepared directory. The optional helper profile needs elasticsearch-py 9.6.2. Run `mkdir -p profiles`, inspect host load, then run `timeout 90 env/bin/python parallel-deletes.py mark pending >helper.log 2>&1` on an idle host. It checks IDs, results and the final row count for 32,000 deletes. Treat it as a profile. For the source and parsing probe, run `differential.py` with psycopg 3 on a disposable empty local server, setting SDB_DRV_HOST to 127.0.0.1, SDB_DRV_PORT to its PostgreSQL port and SDB_DRV_ES_PORT to its ES port. It creates two indices. Never point it at user data.

Before a product push, run pre-commit on the changed files in the review worktree. Check that the remote head did not move. Push the focused change to its named branch. Update its PR description with all measurement rows, test results and outstanding differences. Keep the candidate patches, temporary tools and evidence on the handoff branch.
