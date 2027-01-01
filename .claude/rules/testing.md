---
paths:
  - "tests/**"
  - "resources/otel/**"
---

# Tests

## Where a test goes

- `tests/sqllogic/any/pg/`: behaviour SereneDB shares with PostgreSQL. PostgreSQL is the ground truth: validate on real PostgreSQL before pinning (`scripts/ci/test.py --suite postgres --test 'postgres:*:pg/any/<file>.test'`, which runs the file against the image `tests/sqllogic/fixtures/postgres`); outcomes must match, error text may differ. A difference SereneDB makes on purpose, or a minor one, keeps the test in `any/` as an `onlyif`/`skipif` pair, PostgreSQL's outcome in one record and SereneDB's in the other; a difference that is a bug gets an issue.
- `tests/sqllogic/any/duck/`: behaviour SereneDB shares with DuckDB where PostgreSQL has none. DuckDB 2.0.1 is the ground truth, the same way (`scripts/ci/test.py --suite duck --test 'duck:*:duck/any/<file>.test'`, [tests/sqllogic/README.md](../../tests/sqllogic/README.md), "DuckDB as the reference").
- `tests/sqllogic/sdb/`: SereneDB only. `tests/sqllogic/pg/`: PostgreSQL only, validating the spec.
- A test of many similar cases, or one derived from another file, is a generator under `tests/sqllogic/generators/`, whose output is never committed ([tests/sqllogic/README.md](../../tests/sqllogic/README.md), "Generated Tests").
- `tests/sqllogic/recovery/`: a fresh serened per file, for crashes, restarts and anything server-wide ([sqllogic.md](sqllogic.md)).
- `tests/pg_regress/`: PostgreSQL's own regression suite, which nobody edits; what SereneDB fails of it is listed there ([tests/pg_regress/README.md](../../tests/pg_regress/README.md)).
- `tests/server/<area>/`, `tests/iresearch/`: gtests, for isolated C++ logic a sqllogic test can't reach well.
- `tests/drivers/<lang>/`: client drivers over the wire, on the shared spec in `tests/drivers/spec/`; `tests/drivers/psql/` pins psql's output; `tests/drivers/network/`: pg_hba matching.
- `tests/drivers/stress/`: concurrency and soak profiles, and the harness's own pytest tests (`test_*.py`, the `stress:harness` unit); `tests/drivers/sqlsmith/` and `tests/drivers/fuzz/`: fuzzers.
- `tests/bench/micro/`: microbenchmarks; `tests/bench/<name>/`: end-to-end benchmarks of a whole workload that the `bench` suite compares between two builds ([tests/bench/README.md](../../tests/bench/README.md)); `scripts/perf/`: one-off performance scripts.
- `third_party/re2/re2/testing/`: the re2 fork's own suites, whose exhaustive and random tests check every matching engine against a backtracking reference; CI runs them when `third_party/re2` or what it builds against changes.
- `third_party/croaring/tests/`: the CRoaring fork's own cmocka tests, built against upstream cmocka in `third_party/cmocka`; CI checks cmocka out and runs them only when `third_party/croaring` or its wiring changes.
- `scripts/ci/tests/`: pytest tests of the scripts, which pre-commit runs when anything under `scripts/` changes.
- `tests/resources`: the data files that only tests read, in a submodule of our own that nothing clones by default. `test.py` downloads and checks out only the top-level directories that the units of the run read (in CI everything, since branches share a machine's checkout, also ones whose `test.py` expects all of it), so a test names its directory right after the variable, `${TEST_RESOURCES}/<directory>/` in a sqllogic test and `{TEST_RESOURCES}/<directory>/` in a python driver test, and data that few tests read gets a directory of its own. Before running such a test by hand: `git submodule update --init --checkout --depth 1 tests/resources`, which brings everything, or `git -C tests/resources sparse-checkout add <directory>` in a checkout `test.py` made. What a benchmark compares between two revisions stays in this repository, since a side reads its queries from its own commit.

## When a change needs one

- A bug fix, always ([CLAUDE.md](../../CLAUDE.md), "Evidence"); a bug a plain test can't reach (a race, an error or a crash at one spot) gets a fault point.
- A new feature or behaviour change: a sqllogic test in the right subtree, plus a gtest for isolated logic worth pinning.
- A change to plan shape or to which execution path runs: tests pin both `EXPLAIN` and the results, across the shapes it affects.
- Shared low-level code: run its whole sibling test file, and add adversarial inputs (a NULL first row, an all-NULL chunk, boundaries, strings longer than the 12 bytes `string_t` inlines, since inlined ones hide lifetime bugs).
- Anything checked by hand (a crash loop, a driver check) becomes a committed recovery or driver test.
- Never edit a test or an expectation to make a failure go away.
- After a port from upstream DuckDB, a changed error text is fine (update the test); an internal error, an assertion or ok -> error is a regression; for error -> ok, find out why before changing the expectation.
- An imported DuckDB test ([tests/sqllogic/README.md](../../tests/sqllogic/README.md), "DuckDB's tests") is adapted, never removed, and keeps DuckDB's expected values: one changes only when PostgreSQL's behaviour, which wins where the two differ, or its wire format forces it, and only after a cast in the query can't keep it. The adapted test reads as our own do, with PostgreSQL's column names and an exact comparison: `control comparemode duckdb` and `show-column-names false` go, except that DuckDB's answer files (`<FILE>:`) need the first. A test only SereneDB passes moves out of the `duck` and `duckdb*` folders.
- Removed code takes its gtests with it; a sqllogic test changes only when the behaviour it pins changes. No tests that only assert something is gone.

## Running

- `scripts/ci/test.py --build-dir <build>` runs the suites as CI does: every test as a unit in one queue over the machine, the servers and services the units need, a watchdog that saves every thread's stack on a hang, and a summary in `out/test/summary.txt` (every unit in `out/test/results.jsonl`, a failed unit's logs under `out/test/units/`). `--suite` and repeated `--test '<unit glob>'` scope it, `--list` prints the units it would run, `--fast` skips `.test_slow` files, `--corpus` adds the sqlite corpus, `--long-tests` the gtests too long for a PR run. It is the only test runner.
- `--server <host>:<port>` runs the sqllogic units against a server you started (CLAUDE.md, "Local smoke server"), for an edit-run loop. With `--build-dir`, a build or the prefix of an installed package such as `/usr`, the files that change the whole server ([sqllogic.md](sqllogic.md)) leave yours alone and start their own. `--override` rewrites the files with the results, on one wire engine, and records the generated tests' values.
- `--suite pg-regress` runs PostgreSQL's regression tests against serened, `--pg-regress` beside the other suites, and against PostgreSQL too where the run has the postgres suite; they need psql 18 ([tests/pg_regress/README.md](../../tests/pg_regress/README.md)).
- `--suite es-regress` compares writes, searches and index requests with a real Elasticsearch node. `--es-regress` adds it to another run. See [tests/es_regress/README.md](../../tests/es_regress/README.md).
- `--suite postgres` runs the tests under `pg/` and `any/pg/` against PostgreSQL, `--suite duck` those under `duck/` and `any/duck/` on DuckDB's library (it needs `DUCKDB_LIB_DIR`, [tests/sqllogic/README.md](../../tests/sqllogic/README.md)); `--postgres` and `--duck` add them beside other suites, `all` or `changed`. `--suite cancellation` cancels queries of random sqllogic files at random moments, on both wire engines, and checks that serened keeps answering; every run picks its files and moments anew, and `SDB_CANCEL_SEED=<seed>` replays the run whose log names that seed.
- `--suite sqlsmith` fuzzes one server with sqlsmith for `--fuzz-seconds`. A failed run keeps the last queries of each sqlsmith instance with the unit's logs, the final one of each running when the instance stopped; `SDB_FUZZ_SEED=<base seed>` replays the run whose log names that seed, only with the sqlsmith version that log names ([tests/drivers/sqlsmith/README.md](../../tests/drivers/sqlsmith/README.md)).
- `--suite bench` runs the benchmarks of `tests/bench/` on an optimized `--build-dir` and, with `--bench-baseline <another optimized build>`, compares the two in alternating rounds: `out/test/bench/diff.md` lists every case, changes first, with the plan and profile behind each, and `diff.csv` the same rows. `--test 'bench:<name>:<case>'` picks cases, `--bench-scale` the dataset size and `--bench-profile` records `perf` profiles of both sides. It is not a default suite; a local run is a lead that the PR's **Benchmarks** run confirms, on a CI machine it has to itself while it measures ([ci.md](ci.md)).
- The sqlite corpus (`tests/sqllogic/any/pg/sqlite`) is a submodule nothing clones by default: `test.py --corpus` checks it out and runs it, and CI does only when a run asks for it ([ci.md](ci.md)).
- Choose the parallelism before a run (`--jobs`, `nproc / 2` when the machine is shared), never after a failure: a test that fails under load is a bug.
- gtests are commands of `serenedb` in a build with `SDB_GTEST`: `serenedb test` (`tests/server/`), `serenedb iresearch-test`, `serenedb iresearch-load-test` (one process) and `serenedb re2-test`. One test runs directly (`serenedb test --gtest_filter=...`); more go through `test.py --suite gtest` (`iresearch`, `iresearch-load`, `re2`).
- Drivers: `tests/drivers/run.sh --port <port> --lang <lang>`, only for languages whose toolchain is installed; a skipped language is not a pass.
- DuckDB's and the extensions' SQL tests are sqllogic and recovery tests ([tests/sqllogic/README.md](../../tests/sqllogic/README.md), "DuckDB's tests").
- re2 fork suites, in a build with `SDB_GTEST`: `test.py --suite re2`.
- CRoaring fork tests, in a build with `SDB_GTEST`: `git submodule update --init --checkout third_party/cmocka` (`git submodule update` skips it otherwise, and a build without it leaves CRoaring's tests out; run it again after a cmocka bump), then `ninja croaring-tests` and `test.py --suite croaring`. Their data paths, to their own data and to `tests/resources`, are relative to `third_party/croaring`, so a binary run by hand runs from there.
- Coverage of a change, as CI's `dev` reports it: a build with `-DSDB_COVERAGE=On` (`cmake --preset clangd -B build_cov -DSDB_COVERAGE=On`), the tests through `test.py --build-dir build_cov`, then `scripts/coverage/diff.py --build-dir build_cov --profiles out/test/profiles --out out/coverage`; `--html` also renders the changed files. What the whole system leaves uncovered comes from the nightly ([ci.md](ci.md)): `scripts/coverage/nightly.py show <component or path>`.

```bash
scripts/ci/test.py --build-dir build_clangd --suite sqllogic --test 'sqllogic:*:sdb/pg/simple/*'
scripts/ci/test.py --build-dir build_clangd --suite recovery --test 'recovery:recovery/<file>.test'
scripts/ci/test.py --suite sqllogic --server 127.0.0.1:<port> --test 'sqllogic:*:sdb/pg/simple/*'
scripts/ci/test.py --build-dir build_clangd --suite gtest --test 'gtest:serenedb-tests:*StorageVersion*'
```

## When you change ...

- **A python driver test file:** add it to the list in `tests/drivers/python/run.sh`, or nothing runs it. CI gives a file it has no timings for 180 s in `dev` and `perf`, so a new file stays well under that; split a longer one and share its helpers through a module beside it. A test that arms fault points carries `@pytest.mark.faults` (a test that only adapts takes the `faults` fixture): `test.py` passes the build's `SDB_FAULT_INJECTION`, and without it the marked tests skip, without asking the server.
- **A driver's dependency manifest:** the CI image installs from it ([ci.md](ci.md), "CI images").
- **The OpenTelemetry schema** (`resources/otel/otel_schema.sql`): `scripts/otel/schema.py generate`; its conformance fixtures: `scripts/otel/fixtures.py generate`.
