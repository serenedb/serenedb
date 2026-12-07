# DuckDB test suites

Driver for every DuckDB-level test suite we vendor: DuckDB core's own test tree
plus each extension's. They run through DuckDB's `unittest` binary against the
same serenedb build that statically links those extensions.

This is the DuckDB-level layer. The serened-level layer (pg-wire end-to-end) is
the regular sqllogic tree under [tests/sqllogic/](../sqllogic/).

## Prereqs

- A configured build dir. The `unittest` binary is built by default; run
  `ninja unittest` after a change. Configure with `-DSDB_BUILD_DUCKDB_UNITTESTS=OFF`
  to skip it, and no DuckDB suite runs.
- `docker` for the suites with services: `scripts/ci/test.py` starts each service
  when the first test that needs it runs.
- PySpark for the `iceberg` suite's data ([The iceberg fixture](#the-iceberg-fixture)):
  the CI image has it, so without it on the host run the suite through
  `scripts/ci/run_shard.sh`.

## Running

```bash
scripts/ci/test.py --build-dir build_clangd --suite duckdb                         # every suite
scripts/ci/test.py --build-dir build_clangd --suite duckdb --duckdb-suite core     # just duckdb core
scripts/ci/test.py --build-dir build_clangd --suite duckdb --duckdb-suite iceberg --duckdb-suite inet
scripts/ci/test.py --build-dir build_clangd --suite duckdb --duckdb-suite interop  # DuckDB files against the official duckdb/duckdb image
scripts/ci/test.py --build-dir build_clangd --suite duckdb --test '*test/sql/aggregate/*'
```

The binary registers core's test tree plus each statically linked extension's
(`LOAD_TESTS`/`TEST_DIR` in `.github/config/extensions/<ext>.cmake`), so a suite
is selected purely by name filter. Those filters are also what makes `.test_slow`
run: those files carry Catch2's hidden `[.]` tag, which an unfiltered run skips.

Every test file is a result of its own (`duckdb:<suite>:<file>`, and the `cpp`
suite's cases likewise), run in batches of about 30 seconds of work by one
`unittest --jobs 2` each. Every copy of `unittest` has its own scratch dir
(`duckdb_unittest_tempdir/<run>/`), `HOME` and spill directory. Some files run one
at a time: the `postgres_scanner` suite's share the fixture's `postgresscanner`
database and reuse table names, the S3-gated httpfs tests share bucket objects,
and the core tests that check wall-clock windows around their sleeps would see a
commit's fsync stall past the window next to other files' load. A config's skip
entries are reported as skipped results with their reason.

In CI the suites a diff opens come from `scripts/ci/classify-changes.sh`:
duckdb itself or any dependency it shares selects every suite, while an
extension-only dependency selects just that extension, and the storage version
list in `third_party/duckdb_versions` selects none: a new SereneDB storage
version changes neither DuckDB nor iresearch.

## Branches

Every repo in the table below is a `serenedb/<name>` fork. Each update builds a new branch `vYYYY.MM.DD` in every fork from scratch, and serenedb's gitlinks point at those heads (`scripts/check_submodule_pointers.py` refuses a gitlink that no version branch contains, unless it heads an open PR into the current version branch or a newer `vYYYY.MM.DD-wip` branch, both of which `scripts/land.sh` lands). A version branch is never rewritten once created; the next update makes a new one.

The first-parent history of a version branch, oldest first:

1. upstream `main` at the update;
2. DuckDB's own patches for that extension, the files under `.github/patches/extensions/<ext>/` of the new duckdb, one `duckdb ext patch: <file>` commit each, in file order. They adapt the extension to DuckDB `main`'s API, and upstream applies them itself sooner or later: a patch whose content upstream already has (`git patch-id --stable`) is dropped, never re-applied;
3. real merges of the repo's release branches (`v2.0-cyanoptera`, then `v1.5-variegata`, where it has them), with every conflict resolved inside the merge commit. This tip is the **boundary**: `<boundary>..HEAD` is exactly our patchset;
4. our patchset: linear, one commit per topic, conventional-commit subjects, every commit formatted on its own;
5. duckdb only: one `regen:` commit with everything the generators produce.

Upstream merges pull requests as merge commits (duckdb's PR titles are the merge subjects), so `git log --first-parent` reads as one entry per PR.

Between updates, our changes go into the current version branch as pull requests on top of its head, and in duckdb each one ends with its own `regen:` commit (`scripts/duckdb_family.sh regen`). The next update replays all of them, from the boundary to the version branch's head, and makes one `regen:` commit in place of every `regen:` commit it leaves out.

### Review PRs

An update is reviewed patchset by patchset. Every fork whose upstream is in the `duckdb` organization has one review PR from `mbkkt/update-duckdb` into `mbkkt/update-duckdb-base`. Other vendored forks (re2, OpenBLAS) have none. The review PRs are permanent: they are never merged or closed, and every update reuses them, so a patch's review history stays in one place.

1. Build the update on `mbkkt/update-duckdb` (the recipe below) and force-push it while the update is in review.
2. Force-push `mbkkt/update-duckdb-base` to the fork's boundary. The PR then shows exactly our patchset.
3. Link every review PR from the serenedb PR of the update. Push each head to `vYYYY.MM.DD-wip` as well, the date of the update, and point the gitlinks at it: the PR's `pre-commit` status stays pending while it is in review.
4. `scripts/land.sh` turns each `vYYYY.MM.DD-wip` into the version branch `vYYYY.MM.DD` when the serenedb PR lands. A version branch is never force-pushed.

| fork | review PR |
|---|---|
| `third_party/duckdb` | https://github.com/serenedb/duckdb/pull/137 |
| `third_party/duckdb_httpfs` | https://github.com/serenedb/duckdb-httpfs/pull/5 |
| `third_party/duckdb_iceberg` | https://github.com/serenedb/duckdb-iceberg/pull/26 |
| `third_party/duckdb_postgres` | https://github.com/serenedb/duckdb-postgres/pull/10 |
| `third_party/duckdb_inet` | https://github.com/serenedb/duckdb-inet/pull/2 |
| `third_party/duckdb_azure` | https://github.com/serenedb/duckdb-azure/pull/2 |
| `third_party/duckdb_spatial` | https://github.com/serenedb/duckdb-spatial/pull/4 |
| `third_party/database-connector` | https://github.com/serenedb/database-connector/pull/3 |

### The update of 2026-10-06

| submodule | upstream | `main` | merged | ext patches | boundary |
|---|---|---|---|---|---|
| `third_party/duckdb` | duckdb/duckdb | `a770db1197` | `v2.0-cyanoptera` `57c755a991`, which contains `v1.5-variegata` `069cc9f9b5` | none | `039e6d6b06` |
| `third_party/duckdb_httpfs` | duckdb/duckdb-httpfs | `53b78e97a5` | `v1.5-variegata` `b26737e` | 0003-duplicate-secret-option-error | `954e6d913b` |
| `third_party/duckdb_avro` | duckdb/duckdb-avro | `0eb4902b25` | `v1.5-variegata` `a54bd17` | none | `4a0e73dc6a` |
| `third_party/duckdb_iceberg` | duckdb/duckdb-iceberg | `25509bdb99` | `v1.5-variegata` `5dcf5070c5` | 0002-alter-info-column-path, 0002-logical-type-info-header | `0f916a28eb` |
| `third_party/duckdb_postgres` | duckdb/duckdb-postgres | `a0fcfdece4` | `v1.5-variegata` `1ddd672176` | none | `5c0e19c377` |
| `third_party/duckdb_inet` | duckdb/duckdb-inet | `61ce2d7245` | none | none | `61ce2d7245` |
| `third_party/duckdb_markdown` | teaguesterling/duckdb_markdown | `769f8c0e39` | none | none | `769f8c0e39` |
| `third_party/duckdb_azure` | duckdb/duckdb-azure | `0ce9955c44` | `v1.5-variegata` `73bd62b` | none | `e3f6f2cc18` |
| `third_party/duckdb_spatial` | duckdb/duckdb-spatial | `2b072abd2a` | `v1.5-variegata` `9bfcf30e` | all 17: 0003 to 0013 in file order, then 0007-function-set-shared-ptr | `dae76d3f` |
| `third_party/database-connector` | duckdb/database-connector | `73d27b7` | `v1.5-variegata` `0a8505f` | none | `5ee92ce63e` |
| `third_party/avro` | apache/avro | `28cb08c15` | none | duckdb-avro-c `patched_new_main`: `apply patches`, then PRs 1 to 10, the last merged as `51ab9b2d3` | `2dd111a1bf` |

- DuckDB's `v1.5-variegata` is contained in its `v2.0-cyanoptera`, so only `v2.0-cyanoptera` is merged. Its conflicts with `main` (`main`'s DEFERRED constraints against `v2.0-cyanoptera`'s constraint index oids) are resolved as in upstream's open pull request that merges `v2.0-cyanoptera` into `main` ([26558](https://github.com/duckdb/duckdb/pull/26558), with its window evaluation fixes), and the newer `v2.0-cyanoptera` commits are merged on top.
- Upstream already has DuckDB's postgres_scanner patches (0002-builtin-parser, 0003-catalog-set-concurrent-clear) and its azure patch (0001-fix-azure-storage-cstdint), so none of them is applied.
- inet has no release branches, and markdown's `v1.5-variegata` and spatial's `v2.0-cyanoptera` are contained in their `main`, so none of them is merged. DuckDB's inet patches target the v1.4 C++ layout while inet `main` is a C-API extension, so they are not applied; our port commit carries that adaptation.
- In spatial, `0007-function-set-shared-ptr` applies only after `0013`, and `0014-spatial-join-logical-cast` is not applied: `v1.5-variegata` already has its change.
- DuckDB writes its iceberg patches against the iceberg commit it pins, older than iceberg `main`. Iceberg `main` already has `0001-can-autoload-extension-database` and its own port of `0001-table-function-signature-options`, so neither is applied, and `0002-alter-info-column-path` goes in with `git apply --3way`.
- DuckDB's avro-c changes apply to Apache `main` with three conflicts, all where Apache's tree moved on: the CMake package lookups (`apply patches`), the test list (PRs 2 and 9), and PR 9's block reader, whose block count and size check absorbs Apache's own negative block size check ([apache/avro 3623](https://github.com/apache/avro/pull/3623)). None is dropped.

### The update of 2026-10-20

Upstream did not move: the boundaries of 2026-10-06 stand, and every fork's tree is its 2026-10-06 head's. Each patchset was rebuilt one commit per concern, and duckdb's ends with one `regen:` commit in place of the sixteen its pull requests had added.

### The update of 2026-12-05

Upstream did not move: the boundaries of 2026-10-06 stand. Every patchset is regrouped by topic, and duckdb's generated files leave every commit for one `regen:` commit at the end, in place of the 21 of its pull requests. duckdb goes from 2104 commits to 165, 34 of them upstream cherry-picks, httpfs from 47 to 6, postgres from 34 to 11, azure from 28 to 4, database-connector from 10 to 3, inet from 7 to 2, iceberg from 58 to 8 and spatial from 23 to 6.

Every fork's tree is its `v2026.10.20` head's, but duckdb's, which differs in two places: compact plans honor the `deterministic` renderer setting, which the EXPLAIN ANALYZE tests need now that they print `FORMAT compact`, and `block_codecs.hpp` loses a blank line that `format.py` removes. `buffer_pool.cpp` and `standard_buffer_manager.cpp` no longer carry the tail of a removed function after its closing brace, which a `v2026.10.20` commit had left there for the next one to delete.

### Arrow, Avro and Markdown, in-tree since 2026-11-30

Three extensions are the duckdb fork's own code, each with its tests under `test/sql/<name>` and their data under `data/<name>`. Each is a copy of its fork's head of 2026-11-30, the fork keeping its history, and started from the upstream commit below. Our patchsets had rewritten most of each, so upstream is never merged: at each update its new commits are read, and what makes our code better is written into it by hand, with upstream's tests. `read up to` is the last upstream commit read.

| extension | upstream | started from | copied from | read up to |
|---|---|---|---|---|
| `arrow` | duckdb/duckdb-nanoarrow | `e390b9b4f8`, added on 2026-11-18 | serenedb/duckdb-nanoarrow `ecb4ff4e18` | `e390b9b4f8` (no newer commit on `main` or a release branch) |
| `avro` | duckdb/duckdb-avro | `4a0e73dc6a` (update of 2026-10-06) | serenedb/duckdb-avro `3b18aba552` | `47718cf` (2026-11-25) |
| `markdown` | teaguesterling/duckdb_markdown | `769f8c0e39` (update of 2026-10-06) | serenedb/duckdb_markdown `e1d9d0917b` | `a015e39` (2026-12-06) |

What the update that read them took, and left:

- **avro, taken:** `TIMESTAMPTZ_NS` read from and written as `timestamp-nanos` with `adjust-to-utc` (`9c750cc`). Upstream's tests of file structs with open options (`e59434b`), null types (`aa89fc6`), decimal fixed sizes (`5e8f27d`), rows at block boundaries (`550caed`), decimals as bytes (`72546ca`), the `schema` option (`2a31ac5`, `9fd65a3`), large compressed blocks (`0376c2b`) and millisecond timestamps under UTC (`bcac54c`): our reader already does what they check.
- **avro, left:** the bzip2 codec (`0376c2b`) needs a new library (#2830); RAII around avro-c (`f5ee75c`) and the avro-c bumps, as our reader doesn't use avro-c; the C++ API ports, Wasm, CI and DuckDB bumps.
- **markdown, taken:** file names read as written first, then with a git `?ref=` cut and reflog `@{...}` names kept (`a240b75`); heading ids by Pandoc's `auto_identifiers` rule (`7aecd96`); table cells and indented runs that survive the writer (`d219ca4`); the block vocabulary at spec 1.6 (`5d0955c`, `30d16d7`, `8678569`); Pandoc block attributes read and written, with the fixes of their review (`c0062c1` to `6f49838`), and all their tests.
- **markdown, taken differently:** the attribute pre-pass overwrites what it takes with spaces instead of removing it, so lines keep their endings and numbers, and the line-ending fixes `e962229`, `62caa33` and `6f49838` have nothing to fix; an HTML block's start follows our cmark-gfm (`<!` then an uppercase letter); block attributes are written only at the top level, where the readers take them back; a code block's info string escapes a trailing attribute list as a heading's text does; plain, container and unknown text blocks escape div fences as a paragraph does; section ids take a heading's `{#id}` as the blocks do; a file over the div attribute limit fails with the reader's error, which `ignore_errors` skips.
- **markdown, left:** the COPY TO callback templates (`08b7415`), as COPY is the formats engine; the class rename (`6faa32f`); the conformance SQL and upstream's docs, which our tests keep a copy of as data; the line-ending fuzz script (`b8efbdd`), CI tooling the pre-pass makes moot; CI and style commits.

- The formats engine reads and writes the Arrow IPC format itself, so neither apache/arrow-nanoarrow nor flatcc is a submodule any more. The arrow tests' data includes the 24 arrow-testing IPC integration files.
- Markdown's tests read the extension's own README and docs, kept under `data/markdown/repo`. cmark-gfm stays a submodule.

### Our patchset by area (duckdb core)

- **Parser and grammar:** PostgreSQL's surface in the core grammar (CREATE FUNCTION/PROCEDURE, roles and grants, FDW servers, text search dictionaries, subscriptions, REINDEX, LISTEN/NOTIFY, DISCARD, SET/RESET/SHOW scoping, TRUNCATE CASCADE/RESTART, pg_dump's sequence forms, opclass CREATE INDEX, VACUUM options, SELECT INTO, regex/SIMILAR TO/BETWEEN SYMMETRIC/JSON operators, tokenizer operators) and PostgreSQL literals (booleans, digit separators, ISO 8601 durations, `'{...}'` arrays).
- **Catalog:** roles, databases, foreign servers and tokenizers as catalog entries with stable oids and permissions; renames of every entry kind through one template; schema sets shared across a rename; `SqlCompatibility::POSTGRES`; dependency `owned_by`; catalog-log WAL records; triggers stored with their tables.
- **Commit path and storage:** the catalog log on upstream's group commit, the pre-checkpoint hook, two-phase commit with the server's stores, SereneDB storage versions in the low half of `StorageVersion`, and the refusal of SereneDB-only state in DuckDB files.
- **Compression and scans:** the columnstore's codec ids and compression levels, the 12-bit and prefix variants of FSST, the compiled zonemap checker, `TableFilterPushdown`.
- **Functions and binding:** PostgreSQL functions and casts, implicit-cast ranking of string literals, the date_trunc family with monotone predicate ranges, bucket rewrites, aggregate input dedup.
- **Table functions and indexes:** point lookups for CSV, parquet, JSON, text and DuckDB files, `consume_top_n`, `set_scan_order`, external index hooks keyed by stable column id.
- **Client API and execution:** typed parameter hints, a caller-driven result collector and inline single-task driving for the pg-wire session, session-scoped `threads`, sink-lock reductions.
- **Common layer:** `duckdb::mutex` as `absl::Mutex`, absl hash containers, string_view APIs, simdutf validation, fmt formatting.
- **Dependencies:** fmt, fast_float, re2, zstd, brotli, lz4, snappy, zlib-ng (for miniz), jemalloc, abseil and ada come from serenedb's `third_party` instead of duckdb's bundled copies; httplib is gone and httpfs is curl-only.
- **ICU:** the icu extension carries the text layer (break iteration, normalization, casing, locales) and the Unicode property tables that iresearch, the server and re2 use instead of ICU itself.
- **Tests:** expectations for PostgreSQL rendering and our error texts.

### The update recipe

Run it in every fork, the parents first (duckdb, then the extensions, then serenedb's gitlinks):

```bash
cd third_party/<submodule>
git config rerere.enabled true
git fetch upstream                                  # by URL if there is no remote: the table's upstream column
git switch --no-track -C mbkkt/update-duckdb upstream/main
for p in <new duckdb>/.github/patches/extensions/<ext>/*.patch; do    # skip what upstream already has
  git apply "$p" && git add -A && git commit -m "duckdb ext patch: $(basename "$p" .patch)"
done
git merge upstream/v2.0-cyanoptera                  # duckdb only
git merge upstream/v1.5-variegata
git cherry-pick $(git rev-list --reverse --no-merges --invert-grep --grep='^regen:' <previous boundary>..<previous vYYYY.MM.DD>)
```

Then regenerate, format, build, run every suite here and the serenedb sqllogic, recovery and gtest runs, and push the head and the boundary to the review PR's branches. Once the review and CI are done, the head becomes `vYYYY.MM.DD` (created, never forced) and serenedb's gitlinks move to it, before the serenedb PR merges.

Rules for the rebuilt series:

- Group the series by topic: the area a commit's subject names, its fixes and speedups included. Where a commit of another topic changes lines a topic wrote, the topic continues after it as `part k of n`, and topics that keep splitting each other become one. Upstream cherry-picks stay their own commits. Every commit is whole: no file in it is a broken mix of two versions.
- Resolve conflicts toward the final state; history is free. Fold a fix into the commit that introduced the problem (`fixup!` + autosquash), drop what upstream has (compare content with `git patch-id --stable`, never reachability: rewritten copies of upstream commits are not reachable from upstream), and keep a commit we still need even when upstream has a similar change, reduced to what upstream lacks.
- Nothing of ours is lost. Before pushing, account for every commit of the previous series in every fork, the pull requests merged after its update included: carried (same patch-id or subject), folded into another commit, or superseded by upstream, naming the upstream code that does the same. Then compare the two series as net diffs against their boundaries: a line ours added that is gone from the new tree needs one of those explanations, and passing tests are not one. Where upstream built the same thing as we did (WAL group commit, the curl client), keep upstream's design and port our improvements onto it (parallel syncs on network file systems, no body copies) instead of keeping only upstream's.
- No settings or pragmas that do nothing. A setting that upstream keeps only for DuckDB compatibility (a deprecated no-op, one "kept for legacy compatibility", a selector with one choice in our build) is deleted, together with its tests, goldens and docs, so `SET` reports it as unknown.
- Generated files never carry hand edits. In the merges and the cherry-picks, take upstream's side of a fully generated file; at the end, `scripts/duckdb_family.sh regen` runs DuckDB's generators in DuckDB's order on the last patch commit (`make generate-files`, then `scripts/capi_v2_regen.sh`) and commits everything they change as the update's one `regen:` commit. `regen --check` proves the commit is what the generators produce.
- Format each commit with `scripts/duckdb_family.sh format` before committing: DuckDB's own `scripts/format.py` with its pinned clang-format 11.0.1, black, cmake-format and typos. Before pushing, `scripts/duckdb_family.sh format --check --range <upstream main>..HEAD <fork>` proves every merge and commit of the series is formatted on its own. Upstream's own unformatted lines are left to a final `--all` pass.
- Never derive a boundary from authorship or from a local `main`: those refs are stale, and `git merge-base main HEAD` answers far too early.

## Suites and their configs

A suite with a `config/<suite>.json` runs with it as DuckDB's `--test-config`,
listing the tests we skip and why. Everything not on that list is a live regression gate on
the fork -- if a test starts failing, the fork broke it.

A sanitizer, coverage or Debug build (`SDB_SANITIZE` set, `SDB_COVERAGE=On`, or `CMAKE_BUILD_TYPE=Debug`) also runs with [config/slow_build.json](config/slow_build.json). It sets `TEST_MAX_EXECUTION_TIME`, the limit of the tests that stop a runaway query with `SET max_execution_time={TEST_MAX_EXECUTION_TIME}` (declared with `test-env` and its normal default), to 300 seconds.

The skips fall into a few kinds, and the `reason` on every entry says which:

- **Deliberate SereneDB behaviour.** `LOAD`/`INSTALL` are unsupported (extensions
  are compiled into the server binary); the parser is one fixed grammar, with no
  parser, grammar or dialect extensions; `search_path` follows PostgreSQL; `//` on
  `DECIMAL` divides by IEEE 754 like `/`; httpfs is curl-only; spatial is built
  without GEOS, GDAL, PROJ and its persistent RTREE index. Tests for those features
  cannot pass and shouldn't.
- **Needs a live third-party endpoint.** A test that reaches a public bucket
  without a `require-env` guard fails intermittently on the endpoint's answer, not
  on anything the fork does.

The `cpp` suite is DuckDB's C++ test cases (`test/api`, `test/sql_export`, the
storage and appender tests, ...): every Catch2 case of the same `unittest`
binary that is not a sqllogic file, hidden (`[.]`) cases included. It has no
skip list: every case passes. CI runs it whenever it runs `core`.

`SDB_BUILD_DUCKDB_BENCHMARKS` (on by default) also builds DuckDB's
`benchmark_runner` (`$BUILD_DIR/third_party/duckdb/benchmark/benchmark_runner`)
with the same statically linked extensions. Measure only on `build_perf`, and
keep its artifacts out of the checkout the way
[benchmark/micro/parser/README.md](../../third_party/duckdb/benchmark/micro/parser/README.md)
shows: a scratch `--root-dir` with `benchmark` and `extension` symlinked from
`third_party/duckdb`.

## Environment-gated tests

Upstream gates tests that need a service or a credential behind `require-env`. `test.py` provides every service that can run in a container and exports the variables, so these tests run:

| Suite | What runs | Variables |
|---|---|---|
| httpfs | SeaweedFS as `duckdb-minio.com:9000` with upstream's identities, buckets `test-bucket` (versioned), `test-bucket-2`, `test-bucket-public`, the presigned files ([provision_s3.py](provision_s3.py); the TPC-H files and `attach.db` come from this build's `unittest`) | `S3_TEST_SERVER_AVAILABLE`, `DUCKDB_S3_*` (the test files' parameters), `SDB_S3_*` (the server's defaults), `AWS_*`, `S3_*_PRESIGNED_URL`, `S3_ATTACH_DB` |
| httpfs | `python3 -m http.server` on a scratch directory | `PYTHON_HTTP_SERVER_URL`, `PYTHON_HTTP_SERVER_DIR` |
| httpfs, core | the checked-in `data/secrets` with the owner-only permissions DuckDB requires | `TEST_PERSISTENT_SECRETS_AVAILABLE` |
| azure | Azurite on `127.0.0.1:10000` with upstream's containers and `data/` ([provision_azurite.py](provision_azurite.py)) | `AZURE_STORAGE_CONNECTION_STRING`, `AZ_*` |
| azure, httpfs | squid on `localhost:3128` and, with basic auth, `localhost:3129` (upstream's `scripts/run_squid.sh`) | `HTTP_PROXY_RUNNING`, `HTTP_PROXY_PUBLIC`, `HTTP_PROXY_PRIVATE*` |
| iceberg | the REST fixture and the Spark data ([above](#the-iceberg-fixture)), `mitmdump` on `localhost:8878` as its proxy and on `localhost:19133` with the vended-credentials script | `FIXTURE_SERVER_AVAILABLE`, `DUCKDB_ICEBERG_HAVE_GENERATED_DATA`, `HTTP_PROXY_PUBLIC`, `VENDED_CREDENTIAL_REFRESH_PROXY` |
| postgres_scanner | the PostGIS fixture image (`tests/sqllogic/fixtures/postgres`) with `postgis` created | `HAS_POSTGIS`; `SANITIZER_BUILD` when the build sets `SDB_SANITIZE` |

The S3-gated httpfs tests share bucket objects (both `version_id_pinning` tests rewrite the same file), so they run sequentially, like the postgres_scanner suite. One SeaweedFS serves them on `duckdb-minio.com:9000` and the Iceberg fixture on `127.0.0.1:9000`; a service a test writes into restarts, with everything on top of it, before a failed test reruns.

`test.py` starts the S3 server only when `duckdb-minio.com` and its bucket names resolve to one loopback address other than `127.0.0.1`, as upstream requires; the CI container has these hosts:

```
127.0.0.2 duckdb-minio.com test-bucket.duckdb-minio.com test-bucket-2.duckdb-minio.com test-bucket-public.duckdb-minio.com
```

squid and mitmproxy come from the build image; without them on the host the proxy tests stay gated.

What stays gated, and why:

- **No extension loader** (see the skips above): `LOCAL_EXTENSION_REPO*`, `REMOTE_EXTENSION_REPO*`, `LOCAL_EXTENSION_DIR*`, `DIRECT_INSTALL_DIR`, `RUN_EXTENSION_UPDATE_TEST`.
- **Extensions SereneDB does not build**: `require aws` (with it the iceberg `SIGV4_MOCK_SERVER_AVAILABLE` tests), `require ducklake`, `require mysql_scanner`.
- **Code SereneDB does not compile**: `EQUALITY_DELETE_WRITES_ENABLED` needs `ICEBERG_ENABLE_EQUALITY_DELETE_WRITES`, off by default upstream too.
- **Real cloud accounts or identity providers**: iceberg `ICEBERG_AWS_REMOTE_AVAILABLE`, `ICEBERG_SNOWFLAKE_REMOTE_AVAILABLE`, `SNOWFLAKE_*`, `R2_TOKEN`, `NO_REGION_SET`, `AWS_CREDENTIALS_REFRESH_FILE`, `ICEBERG_REMOTE_INSERT_READY`; azure `ABFSS_*` (ADLS Gen2, which Azurite does not emulate), `AZURE_CLIENT_*`, `AZURE_TENANT_ID`, `AZURE_AUTH_ENV`, `AZURE_ACCESS_TOKEN`, `AZ_CLI_LOGGED_IN`, `PUBLIC_AZ_STORAGE_ACCOUNT`; httpfs `HUGGING_FACE_TOKEN*`; postgres `PG_OAUTH_DSN`/`PGOAUTHTOKEN`, `AWS_RDS_DATABASE_AVAILABLE`; iceberg `test_read_geometry_read_with_stats.test`, which reads a public Google Cloud bucket.
- **Other catalog servers**: `NESSIE_SERVER_AVAILABLE`, `LAKEKEEPER_SERVER_AVAILABLE`, `POLARIS_SERVER_AVAILABLE` and the matching `CATALOG_TEST_CONFIG_SETUP` values each need that server and its own generated data; upstream runs each in a separate workflow. Only the REST fixture is set up here.
- **Capabilities the fixture does not declare**: `SCAN_PLANNING_MODE server` and `ATOMIC_COMMIT_CONFLICT_SUPPORT` are absent from upstream's `fixture.json`.
- **Never set upstream either**: httpfs `HTTP_PROXY` would proxy every request of the run, since DuckDB reads it from the process environment; azure `ENABLE_DATA_INTEGRITY` is a gate upstream added to disable its data-integrity test; core `VALIDATE_TAGS` checks the runner's tag selection and only means something under upstream's tag-filtered invocations.

## DuckDB file interop

The `interop` suite checks that a database file with a DuckDB storage version is a DuckDB file: vanilla DuckDB reads what SereneDB writes, and SereneDB reads what vanilla DuckDB writes. It is not a `unittest` suite. [interop/run.sh](interop/run.sh) drives `serenedb shell` and a vanilla `duckdb` copied out of the official `duckdb/duckdb` image (`docker create` + `docker cp` into `$BUILD_DIR/duckdb-<tag>/`; nothing is built, and the CI container gets the docker socket for it).

For each storage version in `INTEROP_STORAGE_VERSIONS` (`v1.0.0 v1.5.0`) and each writer, it writes a file as:

- `checkpoint`: [base.sql](interop/base.sql), checkpointed;
- `wal`: base.sql and [changes.sql](interop/changes.sql), all in the write-ahead log;
- `mixed`: base.sql checkpointed and changes.sql in the log, then the other engine replays and checkpoints it (`mixed-checkpointed-by-*`);
- `compression`: one table per method in `INTEROP_COMPRESSIONS`, forced with `force_compression`.

Each engine then opens its own copy of the file and runs [check.sql](interop/check.sql), the stage's `check_*.sql` and `use_*.sql`, a digest of every table and view, and `pragma_storage_info` of the compression tables. The two outputs must match byte for byte. The digest is the row count and the sum of `hash()` over the rows, because the engines print some values differently (a DOUBLE `0.0` is `0` in SereneDB). The copies are opened read-write with no checkpoint on shutdown: DuckDB 1.5 cannot open read-only a file whose log holds index data. `VANILLA_DUCKDB_TAG` (default `1.5.5`) picks the image, and `VANILLA_DUCKDB` a binary to use instead.

The suite runs with every other suite when duckdb or a dependency they share changes, and alone when only `interop/` does.

### Changing the DuckDB on-disk format

A DuckDB file must hold only what DuckDB reads, so SereneDB-only state (stored generated columns, the columnstore's codecs, owners and privileges, ...) never goes into one. Follow the rules in [Storage compatibility](../../.claude/rules/storage.md#duckdb-database-files), then:

- if DuckDB can store the change, add its DDL/DML to `base.sql` or `changes.sql` and a query to `check_base.sql` or `check_changes.sql`;
- if it cannot, add the refusal to `third_party/duckdb/test/sql/storage/serenedb_state_in_duckdb_file.test`;
- a new compression method or layout goes into `INTEROP_COMPRESSIONS`, when DuckDB has the method;
- run `scripts/ci/test.py --build-dir <build> --suite duckdb --duckdb-suite core --duckdb-suite interop`.

## The postgres_scanner fixture

Three things about the postgres fixture are non-obvious:

- **It runs without a test-config of its own, not with upstream's
  `attach_postgres.json`.** Upstream's config is for the inverse scenario
  (running DuckDB *core's* suite against postgres-as-storage); its
  `on_new_connection: USE pgdb;` breaks duckdb_postgres' own tests.
- **The locale is pinned to `C.UTF-8`.**
  DuckDB rewrites `col LIKE 'foo9%'` into `col >= 'foo9' AND col < 'foo:'`;
  under the postgres image's default `en_US.utf8`, `:` sorts before `9`, so the
  range excludes matching rows and `attach_like.test` fails. Upstream's CI runs
  a C-locale postgres and never hits this.
- **The `tpch` schema is TPC-H at scale factor 0.01** from DuckDB's own `dbgen`,
  loaded through `unittest --stdin` ([provision_tpch.test](provision_tpch.test)):
  `scanner/tpch.test_slow` compares against the sf 0.01 answers.

## The iceberg fixture

The `iceberg` suite runs most of duckdb_iceberg's tests against a live catalog: `apache/iceberg-rest-fixture` with SeaweedFS as its S3 store, the same pair upstream's CI uses. Upstream's tests and `test/configs/fixture.json` hard-code `127.0.0.1:8181` (REST) and `127.0.0.1:9000` (S3), so the fixture always listens there:

- **In CI** the SeaweedFS shared with the S3 tests, the bucket setup and the REST server join the test container's network namespace, so they are on its `127.0.0.1`.
- **Locally** they publish those host ports.

Before the tests, [generate_iceberg_data.sh](generate_iceberg_data.sh) runs upstream's own data generators (`scripts/data_generators`, PySpark 4.0 with the Iceberg runtime jar checked into the submodule) twice: against the REST catalog (`fixture`), and into `data/generated/iceberg/spark-local` (`local`). Many tests compare what DuckDB writes with what Spark wrote, so the reference data comes from Spark itself. The build image carries PySpark, a Java 21 runtime for it (Spark 4.0's Hadoop does not run on newer Java) and the Ivy cache of the Spark packages, so nothing is downloaded. Its log is `out/test/services/iceberg-data.log`.

Generating takes 8-12 minutes, so CI does it once per version of its inputs (the generators, this script, the build image and the service images) and keeps the result in the CI store: the REST catalog's sqlite file, the `warehouse` bucket and the generated files. The tables record absolute paths, so `run_shard.sh` gives every shard the same path for the generated files (`SDB_ICEBERG_DATA`, which the generators take as `ICEBERG_GENERATED_DIR`), and `data/generated` links to it. A shard that finds the archive restores it in seconds instead of running Spark; a local run outside `run_shard.sh` generates as before. The REST server always starts on an empty catalog, and the saved rows are copied into it once it is up: started on existing tables, Iceberg 1.10.1's JDBC catalog never closes the statement that found them, so one connection keeps a read lock and every write on the other fails with `SQLITE_BUSY` (fixed in Iceberg 1.11.0, for which no fixture image is published).

The extension's tests outside the catalog directories run in batches like every suite. The catalog tests run as one unit, in upstream CI's order and with its `--order lex`: `catalog_test_config_setup` with upstream's `fixture.json`, then `catalog_custom_setup` (`FIXTURE_SERVER_AVAILABLE`). They share one REST catalog, its namespaces and its table names, so they run sequentially and in that order: some count the requests or namespaces an earlier test leaves behind. `http_proxy.test` reads the proxy's log from `third_party/duckdb_iceberg/mitmproxy.log`, which the fixture removes when it stops.

## Traps

- **Never pass `--test-temp-dir`.** It also flips `DeleteTestPath` off, which
  turns the per-test `ClearTestDirectory()` into a no-op. Tests that do
  `load {TEST_DIR}/x.db` then inherit the previous test's database and fail with
  `Table with name ... already exists`. The default scratch dir
  (`duckdb_unittest_tempdir/<pid>/` under the test-dir) is gitignored in every
  vendored repo, so there is nothing to work around.
- **`unittest` is ~1.3GB.** That's why it's behind `SDB_BUILD_DUCKDB_UNITTESTS`;
  CI builds it in every config but `perf`.
- **Don't switch these runs to `-r junit`.** Catch2 v2 allows one reporter, so
  the junit one replaces the console output that carries every failure's query,
  expected value and actual value -- and it counts each skipped test as a
  failure, which turns a clean run into hundreds of phantom failures.
