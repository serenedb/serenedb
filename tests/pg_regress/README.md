# PostgreSQL regression tests

PostgreSQL's own regression suite (`src/test/regress` of the release in the
`third_party/postgres` submodule) run against serened the way `pg_regress` runs it
against PostgreSQL: each file through `psql` 18, compared statement by statement
with PostgreSQL's expected output. It measures how much of PostgreSQL's behaviour
SereneDB shares and keeps that from slipping back.

## What passes

- A statement passes when its output is PostgreSQL's expected output (any of the
  file's `expected/<file>_N.out` variants, the one closest to the run).
- An error passes on its SQLSTATE alone, whatever its text: the one PostgreSQL
  raised there, from `sqlstates/<file>.txt`. Where PostgreSQL hides the code
  (`\set VERBOSITY terse`), any error passes.
- The rows of a query without a top-level `ORDER BY` may come in any order.
- `EXPLAIN` output is not compared: plans are SereneDB's own.

A statement that fails because an earlier one did (an aborted transaction, an
object a failed `CREATE` left out, a psql variable a failed `\gset` left unset)
still fails; the report counts it as a cascade, apart from the statements failing
on their own.

## The ratchet

`failing/<file>.txt` lists the lines of the statements known to fail. A unit fails
on a failing statement the list lacks, on a psql that does not end cleanly (a
crash closes the connection), and on a serened that crashes or hangs. A listed
statement that passes only prints, so the list shrinks when someone records it.

Record after a change that makes statements pass. A statement that newly fails is
a regression to fix; record it only when the change means it to fail, and say why
in the PR.

A statement whose outcome varies between runs, because PostgreSQL's expected
output depends on an order SQL leaves open (the rows of a window frame's peers),
is listed as `<line> unstable`: it is not reported when it passes, and recording
keeps it.

## Running

The suite is opt-in: `test.py` runs it only when asked. It needs `psql` 18
(`postgresql-client-18`, the version of the expected outputs) on the `PATH`; `test.py`
checks out the `third_party/postgres` submodule, which a plain checkout leaves out.

```bash
scripts/ci/test.py --build-dir build_clangd --suite pg-regress                         # every file
scripts/ci/test.py --build-dir build_clangd --suite pg-regress --test 'pg-regress:join'
scripts/ci/test.py --build-dir build_clangd --pg-regress                               # beside the default suites
scripts/ci/test.py --build-dir build_clangd --suite pg-regress --override              # record failing/
tests/pg_regress/regress.py join --port <port>                                         # against your server
```

Each file is a unit (`pg-regress:<file>`) on a fresh serened, after `test_setup`
and the files it builds on. A unit's psql outputs are in its directory under
`out/test/units/`; the run's results are in `out/test/pg-regress/serenedb/`,
with `summary.txt`: the pass rate per file and overall, the most frequent errors of
the statements failing on their own, the tokens of their syntax errors, and the
errors PostgreSQL raises where SereneDB does not.

`regress.py` runs one file against a server you started (CLAUDE.md, "Local smoke
server"): it recreates the database `regression`, runs the setup files and the
file, prints the statements failing outside the list, and with `--record` rewrites
the list.

In CI, the trigger comment's **PostgreSQL regression tests** box and the nightly's
`PG_REGRESS` input run it ([ci.md](../../.claude/rules/ci.md)).

## The reference run

The same files against PostgreSQL, from the image `tests/sqllogic/fixtures/postgres`
(which carries PostgreSQL's `regress.so`), where every statement must match its
expected output exactly:

```bash
scripts/ci/test.py --suite postgres --pg-regress                                       # check
scripts/ci/test.py --suite postgres --pg-regress --test 'postgres:pg-regress:*' --override  # record sqlstates/
```

It must pass after any change to the harness, to `setup.txt`, to the image or to
the PostgreSQL version, and it records `sqlstates/`. A file it fails on PostgreSQL
usually builds on another file `setup.txt` does not name.

## Setup files

PostgreSQL runs the schedule in one database, where later files use what earlier
ones created. Here each file runs alone, after `test_setup` and the files its line
in `setup.txt` names, and theirs in turn (`*`: every file before it in the
schedule). The reference run shows the line is complete.

## A new PostgreSQL release

1. Update the fork's `src/test/regress` to the release, and `POSTGRES_VERSION` and
   the tarball's checksum in `tests/sqllogic/fixtures/postgres/Dockerfile`. A new
   major version also needs its psql: in the CI image, and as the version
   `regress.py` requires.
2. Run the reference run with `--override`; complete `setup.txt` until it passes.
3. Record `failing/` against serened.
