# sqllogic tests

The files run through our fork of [sqllogictest-rs](../../third_party/sqllogictest-rs) against serened, over both PostgreSQL wire protocols.

## Running

`scripts/ci/test.py` runs them the way CI does: every file once per wire protocol, on a pool of serened servers it starts from the build, with the services a file needs (MinIO, the Iceberg REST fixture, PostgreSQL, ...) in Docker:

```bash
scripts/ci/test.py --build-dir build_clangd --suite sqllogic --test 'sqllogic:*:sdb/pg/simple/*'
scripts/ci/test.py --build-dir build_clangd --suite sqllogic --list
```

The summary lands in `out/test/summary.txt`, every file's result in `out/test/results.jsonl`, and a failed file's runner log under `out/test/units/`.

The services also hold what the tests from DuckDB's extensions read. MinIO has the buckets `test-bucket` (versioned, with the presigned URLs `S3_SMALL_CSV_PRESIGNED_URL` and `S3_SMALL_PARQUET_PRESIGNED_URL`), `test-bucket-2` and `test-bucket-public` (readable without credentials). Azurite has the containers `testing-private` and `testing-public` (readable without credentials), both holding `tests/resources/duckdb_azure/data`, and `writes`. PostgreSQL has the databases `postgresscanner` (DuckDB's postgres_scanner fixtures) and `postgis`, both in `C.UTF-8`: a test copies one into a database of its own (`CREATE DATABASE ${__DATABASE__} TEMPLATE postgresscanner`), since files run side by side on one service.

`--server` runs the files against a server you started, for an edit-run loop, and `--override` runs them on one wire engine and rewrites the records whose outcome differs from their expectation, leaving every other line as it is; a record it can't rewrite, such as a statement with a typo, fails the unit:

```bash
scripts/ci/test.py --suite sqllogic --server 127.0.0.1:7777 --test 'sqllogic:*:sdb/pg/any/simple/setop.test'
scripts/ci/test.py --suite sqllogic --server 127.0.0.1:7777 --override --test 'sqllogic:*:sdb/pg/any/simple/setop.test'
```

Without a build directory, the runner is built from `third_party/sqllogictest-rs` on first use.

## The sqlite corpus

`any/pg/sqlite` is a submodule of [serenedb/sqllogictest](https://github.com/serenedb/sqllogictest): SQLite's sqllogictest corpus as upstream (gregrahn/sqllogictest, which mirrors SQLite's) ships it, with our changes on top as commits (the C runner removed, the skips for PostgreSQL and SereneDB, PostgreSQL's results where they differ from SQLite's). Every `skipif postgres` and `skipif serenedb` line gives its reason, and where SereneDB differs from PostgreSQL its skip names the issue that tracks the difference. Nothing clones it by default: `scripts/ci/test.py --corpus` checks out the commit its gitlink records and runs it, and a CI run does so only when asked (the trigger comment's sqlite corpus box, the nightly's `CORPUS` input).

Its files are in sqllogictest's original format (no column names, one value per line, results over 8 values hashed), which `test.py` tells the runner. A big file runs as several units of the runner's `--part`, sized from the timing store.

## Generated Tests

A test of thousands of similar cases isn't committed: `test.py` writes it before
every run. Each `generators/<path>.py` prints the test that `test.py` saves as
`<path>.gen.test`, so `generators/sdb/pg/index/phrase_deferred_matrix.py`
produces `sdb/pg/index/phrase_deferred_matrix.gen.test`, and a generator under
`generators/recovery/` writes a recovery test. A generator named with a
service suffix, such as `catalog_pushdown_server_pgscan.py`, writes a
`.gen.test_slow` that runs with that service. `.gitignore` ignores every
`*.gen.test` and `*.gen.test_slow`; edit the generator, not its output.

A generator builds its test with `sqllogic_gen.Test`, which writes the header,
the setup statements and the checks:

```python
from sqllogic_gen import Test, lit

t = Test("Deferred wildcard checks agree with the table itself.", seed=11)
t.dictionary("wdm_kw3", "generate_wildcard_ngrams(keyword(), 3)")
t.table("wdm", "id INTEGER PRIMARY KEY, msg VARCHAR")
t.insert("wdm", (f"({i}, '{lit(word)}')" for i, word in enumerate(words)))
t.index("wdm_kw3_idx", "wdm", "id, msg wdm_kw3")
t.section("Whole values.")
for pred, truth in predicates:
    t.same_rows(f"SELECT id FROM wdm_kw3_idx WHERE {pred}",
                f"SELECT id FROM wdm WHERE {truth}")
t.write()
```

`same_rows(actual, expected)` checks that two queries return the same rows and
records how many they return; `same_scores(actual, expected)` checks that two
queries give each `id` the same `s`; `query(sql)` checks any query by its
whole recorded answer, header and rows, or by its error;
`query(sql, columns, rows)` by its recorded answer of `rows` rows under that
header, by every row it returns for `rows=None`, or by `rows` themselves when
the generator knows the answer; `expect(sql, columns, rows)` checks a query by
the rows the generator worked out itself; `error(sql, message)` expects a
statement to fail with that message;
`onlyif=`/`skipif=` on a statement, a query or an error runs it on one engine
only, such as a PostgreSQL setting SereneDB doesn't have. `connection(name)`
runs the next statement or query on another connection, and `statement` and
`expect` take the record's first line as `kind`, for a retry such as
`statement ok retry $RETRY_ATTEMPTS backoff $BACKOFF_DURATION` after
`control("substitution on")`. `t.rng` is seeded with `seed`, so a generator
writes the same cases on every run. `temporal_gen` holds the shapes of the
temporal tests (a key grouped, a predicate counted) and their rounds, which run
every shape with an optimizer off and on and compare the results;
`search_dml_gen` holds the random DML of the search-table tests, which compare a
search table with a plain one after every step.

A generator whose test would run longer than about 20 s splits it with
`t.part()`: everything before the first `t.part()` is shared, and each part
becomes `<path>.<k>.gen.test` with that setup and what follows its
`t.part()`, so a part builds only the tables and indexes it checks;
`t.parts(items, size)` gives each slice of `size` items a part of its own.

Where only the server knows the answer, such as a row count, a generator prints
`<recorded>`. `test.py` fills those cells from `generators/<path>.recorded`, and
`test.py --override` records them there, as values or, for a query that fails,
as its exact error, which the test then expects in the block form. A line holds
the hash of a query's SQL, with `.2`, `.3` for repeats of the same SQL, then its
values separated by tabs, or `error` and the message; a recorded answer of
whole rows follows its hash line, a row per line indented by a tab;
`generated.py show <generator> [<hash>...]` prints those queries with their
answers, so a review sees which query changed. Adding,
removing or reordering queries adds or removes only their lines; a query with no
recorded value keeps `<recorded>` and fails until `test.py --override` records
it. A query that fails where the `.recorded` file has values or another error is
recorded only with `SDB_RECORD_NEW_ERRORS=1` set; without it `--override` lists
those queries and leaves the file unchanged. Query plans go into a committed
test next to the generated one, like `sdb/pg/index/phrase_deferred_plans.test`.

A generator under `generators/any/pg/` writes a test both wire runs and
PostgreSQL run (`test.py --suite postgres`), as a file under `any/pg/` is.
Record its values with `test.py --suite postgres --override`: PostgreSQL's
answers are the ones SereneDB has to match. A difference SereneDB keeps is a
`skipif serenedb` query next to the same query `onlyif serenedb`: the
postgres run records the first, `test.py --suite sqllogic --override` records
only the second.

## Recovery Tests

Session faults in `sdb/faults/` use `SET [SESSION] sdb_faults` and run against a shared server. Both suites require a build with fault injection.

Recovery tests intentionally crash serened (via `SET GLOBAL sdb_faults = '...'`) and
verify the server recovers correctly on restart. **Each test runs against its
own fresh serened + fresh datadir**, restarted after every crash, so a broken
test cannot cascade-fail the rest. A planned crash exits with 0 or 75; any other
exit fails the test.

After a crash every connection's next record opens a new session, so a test keeps
its connection names across crashes, in a loop too. The first record after the crash
waits for serened with `retry $RETRY_ATTEMPTS backoff $BACKOFF_DURATION`.

```bash
scripts/ci/test.py --build-dir build_clangd --suite recovery
scripts/ci/test.py --build-dir build_clangd --suite recovery --test 'recovery:recovery/alter_rename.test'
```

A failed test keeps its serened logs, one per restart, under `out/test/units/<test>/server/`.

## Tests that need a server of their own

A test that leaves server-wide state other tests can observe, or that breaks on other tests' server-wide activity, goes under `recovery/`, where every file gets a server of its own. `recovery/detach_held_drop_database_pgscan.test_slow` is one: it drops a remote PostgreSQL database that only its own session may hold, while a listing in any other test that is not scoped to one database opens a session on every attached PostgreSQL catalog.

## Iceberg tests: fixture or Google BigLake

`*_iceberg.test_slow` files do not spell out the catalog. They begin with

```
statement ok retry 20 backoff 250ms
${ICEBERG_BOOTSTRAP}

statement ok
CREATE SERVER <name> FOREIGN DATA WRAPPER iceberg_fdw OPTIONS (${ICEBERG_SERVER_OPTIONS});
```

and `test.py` fills both variables, from the fixture or, with `--biglake`, from BigLake:

| catalog | bootstrap | server options |
|---|---|---|
| the fixture (default) | S3 secret `iceberg_ci_storage` for the MinIO warehouse | the iceberg-rest fixture, `authorization_type 'none'` |
| `--biglake` | ICEBERG secret `iceberg_ci_catalog`: `PROVIDER google` from `BIGLAKE_CLIENT_EMAIL` / `BIGLAKE_PRIVATE_KEY` / `BIGLAKE_PRIVATE_KEY_ID`, or your gcloud application-default credentials when those are unset | `bl://projects/$BIGLAKE_PROJECT/catalogs/$BIGLAKE_CATALOG` on `biglake.googleapis.com` |

The bootstrap is shared by every test on one server, so it retries the catalog conflict two
parallel files can hit creating it. Schemas are named after `${__DATABASE__}`, which carries a
per-run suffix, so concurrent runs share one BigLake catalog without colliding. Tests that only
make sense on the fixture (explicit `sigv4`, literal `iceberg_scan('s3://...')` paths) are named
`*_fixture_iceberg.test_slow` and are skipped with `--biglake`. BigLake rate-limits
`LoadTable`, so keep `--jobs` at 2 there:

```bash
BIGLAKE_PROJECT=<project> BIGLAKE_CATALOG=<catalog> scripts/ci/test.py --build-dir build_clangd \
  --biglake --suite sqllogic --suite recovery --jobs 2 --test '*_iceberg.test_slow'
```

CI runs the fixture pass always and adds the BigLake pass (`test.py --biglake` over sqllogic,
recovery and the stress profile) only when the workflow is dispatched with the `BIGLAKE`
checkbox on and the `BIGLAKE_*` repository secrets are present.

## Directory organization

* `any/pg/`: tests that every PostgreSQL-compatible database must pass. PostgreSQL's results are their expected output.
* `any/duck/`: tests that SereneDB and DuckDB must both pass. DuckDB 2.0.1's results are their expected output.
* `sdb/pg/`: tests that only SereneDB must pass, and `sdb/pg/any`, a symlink to `../../any/pg/`; `sdb/duck/any` is a symlink to `../../any/duck/`.
* `pg/`: tests that only PostgreSQL must pass and SereneDB strives to, and `pg/any`, a symlink to `../any/pg/`; `duck/any` is a symlink to `../any/duck/`.

The `sqllogic` suite runs `sdb/` against SereneDB, the `postgres` suite runs `pg/` against PostgreSQL and the `duck` suite runs `duck/` on DuckDB, so `any/pg/` runs on SereneDB and PostgreSQL, `any/duck/` on SereneDB and DuckDB. pre-commit checks the symlinks.

## DuckDB as the reference: the duck suite

Files under `any/duck/` also run on DuckDB 2.0.1 (`test.py --suite duck`, or `--duck all|changed` beside other suites), in the runner's `duckdb` engine: DuckDB's official shared library inside the runner, a new in-memory database per file, every value printed as serened sends it over the PostgreSQL protocol, so one expected result serves both. DuckDB's answers are the ones SereneDB has to match: record them with `test.py --suite duck --override`. The engine has the label `duckdb` (`onlyif duckdb`, `skipif duckdb`), its errors are DuckDB's messages without a SQLSTATE, and its time zone starts as `Etc/UTC`, as serened's test servers run. A file that reads from the internet needs the `internet` suite as well (`--suite duck --suite internet`).

These files use the records DuckDB's own runner has: `loop`, `foreach`, `concurrentloop` and `concurrentforeach` with `endloop`, conditions on loop variables (`onlyif i>=2`), `mode skip`/`mode unskip`, `statement maybe`, `<REGEX>:`/`<!REGEX>:` values and errors, `<FILE>:` results and query labels with `reset label`. The fork's README describes each ([the cookbook](../../third_party/sqllogictest-rs/README.md)); `any/duck/records/` uses them all.

The suite needs a runner built with DuckDB's library. CI's image has it in `/opt/duckdb-2.0.1`, with the extensions DuckDB's tests load, and sets `DUCKDB_LIB_DIR` and `SLT_DUCKDB_EXTENSIONS`, which a local run sets itself: unpack `duckdb-shared-libs-linux-<arch>.tar.gz` of DuckDB's v2.0.1 release into `DUCKDB_LIB_DIR`, and install the extensions `scripts/ci/build-ubuntu.Dockerfile` lists into `SLT_DUCKDB_EXTENSIONS` with the release's CLI (`SET extension_directories = ['<dir>']; INSTALL tpch; ...`): the engine never installs one itself. Without a build directory, `test.py` then builds the runner with them:

```bash
DUCKDB_LIB_DIR=~/duckdb-2.0.1/lib SLT_DUCKDB_EXTENSIONS=~/duckdb-2.0.1/extensions \
  scripts/ci/test.py --suite duck --test 'duck:*:duck/any/records/*'
```

CI's `perf` job runs the `duck/` and `any/duck/` files a change touches, all of them when the runner, the CI image or the test harness changes, and the nightly runs all of them.

## DuckDB's tests

`scripts/convert_duckdb_tests.py` imports DuckDB's SQL tests (every `.test` and `.test_slow` file under `test/` of a DuckDB checkout, by its path below `test/sql/` or, outside it, below `test/`) and places each file by this order: the whole file into `any/pg/duckdb/` when PostgreSQL 18 runs it, else into `any/duck/` when DuckDB runs it, else split into parts that each go by the same order, else whole into `sdb/duck/`. A file that tests persistence goes to `recovery/duckdb/`, where each file gets a server of its own; so does a file that SETs, RESETs or PRAGMAs a setting serened declares global (in `iresearch/runtime/settings.json` or `server/session/settings/specs/`), or uses `SET GLOBAL`, because a superuser's plain SET of such a setting changes it for every session and the other sqllogic files share one serened per run. A DuckDB test configuration (verification modes and the like) is not the test's point: its statement is dropped instead. A thread count is kept: serened's `threads` is the session's, and what a test checks can depend on it, such as the files a parallel `COPY` writes or what fits in a memory limit. `PRAGMA name = value` becomes `SET name = value`, the only spelling serened has. `debug_force_external` becomes the fault point `force_external`, without which a test of a spilling operator runs in memory, and `debug_force_commit_failure` becomes `catalog_append_fails`, so their files go to `recovery/duckdb/` too. DuckDB's runner keeps a session's settings and variables across a `restart`, so the file sets them again after serened restarts; after a `reconnect` the session is new in both. A file that reads DuckDB's log keeps it in memory, DuckDB's default, with `storage='memory'` in each `enable_logging` call that names no storage: serened logs to stdout by default. DuckDB keeps insertion order by default and serened does not, as PostgreSQL: a file whose checks can follow row order (a `LIMIT` or `OFFSET` without `ORDER BY`, a `COPY` to a file, a file read back in its row order) keeps it in each session with `SET SESSION preserve_insertion_order = true`. DuckDB's features run on serened's equivalents: a database DuckDB attaches is a database serened creates (`ATTACH` becomes `CREATE DATABASE`, `DETACH` `DROP DATABASE`, a file detached and attached again a restart, DuckDB's `memory` catalog and `main` schema ours), and its storage, ART index and transaction tests run on our tables, index and transactions; a file that creates databases gets a server of its own too, because databases are server-wide, and so does a file that creates a persistent secret or changes the logging. A foreign catalog and a plain secret belong to their session, so each connection of the file attaches and creates them itself. An object of another database is named with its schema (`db.t` is `db.public.t`), `USE` of a schema sets the search path, and DuckDB's `temp` catalog is `pg_temp`. The sections of a file that list every database's catalog (`duckdb_tables()` and its siblings, `sql_auto_complete`, and PostgreSQL's catalogs the whole cluster shares, such as `pg_database` and `pg_roles`) go there as a part of their own, the whole file when a statement keeps what they list. What has no equivalent is left out: DuckDB's database files from its data, its file options (`READ_ONLY`, encryption) and the checks of its storage layout. Its area table says what makes sense where and which files are dropped; every edit is recorded with its reason. The data files the placed tests read go to `duckdb/` of [serenedb-resources](https://github.com/serenedb/serenedb-resources), with DuckDB's license, read through `${TEST_RESOURCES}`: `tests/resources` pins it as a submodule that `git submodule update` skips, and `test.py` checks it out when a test it runs reads it (`install --resources <checkout>` writes the data to another checkout). Beside the data, `duckdb_import.json` records the upstream commit imported and, per DuckDB file, where it went or why it was dropped, and the edits. A file in `sdb/duck/` or `recovery/duckdb/` keeps DuckDB's expected values and compares them as DuckDB's runner does (`control comparemode duckdb`, `third_party/sqllogictest-rs/README.md`) until it is adapted ([testing.md](../../.claude/rules/testing.md), "When a change needs one"); the other destinations hold the values PostgreSQL 18 or DuckDB 2.0.1 printed and compare them exactly, except a query whose printed float differs from DuckDB's expected one only in its last bits: such a value depends on the platform's math library or on the order of a parallel sum, so that query compares as DuckDB's runner does.

The references run where CI runs the suites that check the placed files. The PostgreSQL 18 behind `--pg` is CI's fixture image (`tests/sqllogic/fixtures/postgres`) with its configuration, and each file runs on both wire protocols: a record the extended protocol fails, such as a catalog column PostgreSQL can't send in binary, fails its reference. It has no lock timeout, so a file that blocks on a lock where DuckDB reports a conflict times out as it would in the `postgres` suite and stays out of `any/pg/`. Its locale is `en_US.UTF-8`, the one of the PostgreSQL `test.py` checks `any/pg/` against, because the order of strings comes from it. DuckDB runs in CI's build image (`scripts/ci/ci.py image`), whose DuckDB 2.0.1, extensions and C library the `duck` suite uses, since a float's last bits and some error texts come from the platform; an error naming an extension that DuckDB lacks there is not DuckDB's answer, and its record stays off `any/duck/`. A reference keeps nothing of the paths of the machine that printed it, in whatever form a result or an error shows them (a path cut at either end, a list of its parts): that stretch matches anything, so CI's paths compare too.

```bash
scripts/convert_duckdb_tests.py import --duckdb <duckdb checkout> --work <scratch> --root . \
  --runner <sqllogictest> --pg '<runner arguments for PostgreSQL 18>' --duck '<runner arguments for the duckdb engine>'
scripts/convert_duckdb_tests.py update --duckdb <duckdb checkout> --work <scratch> --root . --runner ... --pg ... --duck ... \
  [--files <path>... | --range <from>..<to>]
scripts/convert_duckdb_tests.py report --work <scratch> --root .
```

An extension's tests import the same way from its repository's checkout, with `--source <its name>` (`duckdb_httpfs`) and `--duckdb-core <duckdb checkout>`: DuckDB's `src/include/duckdb/main/extension_entries.hpp` tells which extensions DuckDB, the comparison engine, loads itself.

`update` imports a newer upstream commit, or only some files or the files a commit range changed: it places new files, merges each changed file three ways (`git merge-file`: the old upstream version converted, the new one converted, our file) so our edits survive, and lists in `<scratch>/update.json` the conflicts to fix by hand, the files upstream deleted, and the changed files that stay dropped. The same input gives the same output, so the diff of a re-run shows only real changes. A later import checks against the DuckDB release that matches it (`--duckdb-release`).

A dry run takes the steps of `import` one by one (`convert`, `reference --engine pg`, `reference --engine duck`, `place`, `install --root <scratch root> --link-data`), then `check --work <scratch> --build-dir <build>` runs the placed files on serened through `scripts/ci/test.py` (under `sg docker`, as any run of it) before they are in the tree, and `report` lists each failure with its class.

serened answers with PostgreSQL's error messages where DuckDB's tests expect DuckDB's. `relax --work <scratch> --root . --build-dir <build> [--only <placed path glob>]` runs the placed files outside `any/pg/` on serened, skipped ones too, and relaxes each record that expects an error serened words otherwise, up to the file's first other failure: in `any/duck/` the record stays as it is for DuckDB (`onlyif duckdb`) and gets a copy for serened (`skipif duckdb`) that checks only that the statement fails; in `sdb/duck/` and `recovery/duckdb/` the record itself checks only that. Each relaxed serened record has the line `# DUCKDB_ERROR: <DuckDB's expected text>` right above it, so `grep -rn '^# DUCKDB_ERROR:' tests/sqllogic` lists them (#3110), and the import's record lists them per file (`relaxed`), so `install` relaxes them again and `update` keeps them.

## Reference PostgreSQL image

Tests under `any/pg/` also run against real PostgreSQL (`test.py --suite postgres`,
CI's `validate pg` job), so everything they use has to exist there too.
`any/pg/geometry/` needs PostGIS, which the stock `postgres` images do not ship, so
the suite runs `serenedb/serenedb-test-postgres`, built from `fixtures/postgres/Dockerfile`:
`postgres:18.6` plus the PostGIS package from the PGDG apt repo the base image already
configures, and PostgreSQL's `regress.so`, which its regression tests load
([tests/pg_regress/README.md](../pg_regress/README.md)). `fixtures/image_tag.sh` gives its
tag, and a CI run builds it when the registry lacks that tag ([ci.md](../../.claude/rules/ci.md), "CI images").

Installing the package does not enable it. A test that needs an extension asks
for it itself, guarded so SereneDB -- where the same functionality is built in
-- never sees the statement:

```
onlyif postgres
statement ok
CREATE EXTENSION IF NOT EXISTS postgis;
```

Do **not** install extensions into `template1` instead. The runner gives every
test file its own database copied from `template1`, so an extension there lands
in all of them: PostGIS alone adds `spatial_ref_sys` to `public` and grantable
privileges on ~1000 functions, which breaks unrelated tests that enumerate
tables or drop roles.

To make another extension available, append its package to the `apt-get install`
line. PGDG carries ~200 packages for PostgreSQL 18 (`pgvector`, `h3`, `cron`,
`hll`, `hypopg`, ...); `apt-cache search postgresql-18-` inside the image lists
them.

One more trap in that setup: the readiness probe has to go over TCP
(`pg_isready -h 127.0.0.1`). While `docker-entrypoint.sh` runs the init scripts
the server listens on the unix socket only, so a socket probe reports ready
before the database is reachable from the runner.
