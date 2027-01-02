---
paths:
  - "tests/sqllogic/**/*.test"
  - "tests/sqllogic/**/*.test_slow"
---

# Writing sqllogic tests

- Bare `query`, no type letters; expected results start with the column-name header line.
- A multiline `statement error`/`query error` block ends only at two empty lines (with one, it swallows the next record); query results end at the first empty line, and a record's SQL too, so an `endloop` after a statement follows an empty line.
- New errors use the block form, matched as exact text (`db error: ERROR: <message>` after `----`), even where siblings use the one-line regex form. `<slt:ignore>` wildcards a volatile part, sparingly. In `any/pg/`, where PostgreSQL and SereneDB word an error differently, a one-line regex matching both or a `skipif`/`onlyif` pair; in `any/duck/` the same with DuckDB's message (`<REGEX>:` in the block), which has no SQLSTATE.
- Fill expectations with `scripts/ci/test.py --override --test '<unit>'` only for the file you are writing, then check every result against PostgreSQL (DuckDB in `any/duck/`) or the spec, never against what the build returns. A changed record you didn't write is a failure to investigate.
- `connection <name>` applies to the next record only: repeat it before each.
- Results never depend on execution order: `ORDER BY` every multi-row result, round floating-point aggregates. Where `ORDER BY` can't apply (`RETURNING`, `EXECUTE`), `query rowsort`.
- A check that no row comes twice counts an expression: `count(DISTINCT -id)`, `count(DISTINCT name || '.')`. Over a key, a `GROUP BY` or `row_number()` the planner knows that `id` is unique and drops the `DISTINCT`, so `count(DISTINCT id)` is always right, also when rows are doubled. The same for a test that needs a large `GROUP BY`: `SELECT DISTINCT i FROM range(...)` has none.
- Outside `recovery/`, files share one server with other files running at the same time, and the second wire engine reruns each file. None of the servers outside `recovery/` syncs its writes to disk (`fsync_mode` is `none`): their files test results, not durability, and syncing every commit queued them all behind the busiest disk. A file that creates or drops a secret, runs `SET GLOBAL` or `RESET GLOBAL`, or lists every setting with `SHOW ALL` gets a server of its own, whose other settings have their defaults, since a secret serves every path its scope covers, whatever its name. A plain `SET` of a setting whose scope is `GLOBAL` in [settings.md](../../docs/reference/settings.md) reaches the files beside it as well: write `SET SESSION` where the setting has a session value, above all for `preserve_insertion_order`, which decides how every table filled meanwhile stores its rows. Fault points and restarts go under `recovery/`, where each file gets its own server.
- A time limit that only stops a runaway test, unlike a timeout the test checks, scales with the build: `SET max_execution_time = 5000 * ${SDB_SLOWDOWN}`, where `test.py` sets `SDB_SLOWDOWN` to the config's slowdown (1 in perf, 2 in dev, 8 under asan and msan, 12 under tsan), as DuckDB's `test-env TEST_MAX_EXECUTION_TIME` did.
- A `retry` waits for a perf build: `test.py` passes the slowdown to the runner as `--retry-scale`, which multiplies every retry's attempts, so `retry 40 backoff 250ms` waits up to 10 s in perf and 80 s under msan.
- Each file runs in its own database (`${__DATABASE__}`), but ATTACH aliases, roles, servers and databases are server-global: give them names no other file uses (a prefix of the file's own, or `<name>_${__DATABASE__}`; a file's two wire engines never run at once), and filter server-wide listings (`WHERE database_name = current_database()`). Some objects every file shares, such as the database `postgres` and the built-in foreign data wrappers: the second of two writers at once is refused with 40001, so a statement that writes one, a `GRANT` on it for example, is `statement ok retry 20 backoff 50ms`, and a check of its rights reads only the entries of the file's own roles.
- Files go under `${__TEST_DIR__}`, never `/tmp` (`check-no-tmp-in-sqllogic`); `${...}` needs `control substitution on` first (`check-substitution-directive`).
- A test that needs a service is `.test_slow` with the service's suffix (`_s3`, `_azure`, `_iceberg`, `_ollama`, `_kev`, `_pgscan`, `_pgscan_tls`, `_chscan`, `_adbc`, `_adbcpg`): `test.py` starts the service from the name.
- A test that reads from the internet is `.test_slow` with `_internet` in its name, before any service suffix (`<name>_internet_s3.test_slow`): it runs in the `internet` suite, which the nightly and "run everything" runs include and a PR's run doesn't, so a remote server's failure never turns an unrelated PR red. Test data belongs in the test resources, read locally or from the MinIO fixture.
- The nightly also runs the tests on macOS: `onlyif linux` goes before a record that needs Linux itself, such as `/dev/full` or a stack of `sdb_stack_trace()`.
- A test may count on 8 threads (`SET threads = 8`), not on more: `test.py` gives its servers at least that many, also on a machine with fewer cores.
- `.test_slow` means a non-standard run: a service, TLS, a generated fixture. A test that is only slow is `.test`; split it rather than rename it.

## Races

A concurrency bug still gets a test:

- `statement async ok`/`error`, `query async` and `system async ok` run in the background, in order per named connection; `wait` waits for all of them. A synchronous record on a busy connection waits for that connection.
- To keep a step in flight, put the overlapping steps on other connections right after it, then `wait`. No loops: a race test parks a statement on a fault point rather than repeating records. Example: `tests/sqllogic/pg/simple/async.test`.

## Fault points

- In C++ (`iresearch/utils/debug/fault_points.hpp`): `SDB_IF_FAILURE("<name>") { ... }` runs its block when armed; `SDB_WAIT_ON_FAILURE("<name>")` holds threads until disarmed; `SDB_PARK_ONCE_ON_FAILURE("<name>")` parks the first thread until released. Add one where none sits at the spot a test needs.
- Armed with `SET sdb_faults = '<name>'`, disarmed with `'-<name>'`, cleared with `RESET sdb_faults`, which also releases every parked thread; superuser only, only in builds with fault injection (not `bench`/`perf`); `check-fault-points` requires every armed point to exist and every point to be used.
- A test crashes serened only through a fault point whose block calls `SDB_IMMEDIATE_ABORT()`, or stops it cleanly (`shutdown_on_packet`). Any other exit, such as a signal, an assertion or a sanitizer abort, fails the recovery test, even when the test passes after the restart.
- A race step by step: arm a park point, start the statement with `statement async ok` on its own connection, wait for the park with `statement ok retry 40 backoff 250ms` on `SET sdb_faults = '-<name>:parked'`, run the competing statements on other connections, release with `SET sdb_faults = '<name>:release'` from another connection, then `wait` (`recovery/inverted_index_checkpoint_during_cooling.test`).
- A parked thread keeps its locks: a competing statement that needs one (a checkpoint's exclusive lock, a commit's WAL sync lane) runs async, and the release comes once `pg_stat_activity` shows it active. Never park while holding the transaction lock every statement takes when it starts: the test's own release would wait on it.
