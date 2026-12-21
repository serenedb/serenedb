# DuckDB exceptions → `THROW_SQL_ERROR` with PostgreSQL's errors

Goal: the code inherited from DuckDB (`iresearch/`) throws SQL errors through `THROW_SQL_ERROR`, and every error carries the SQLSTATE PostgreSQL 18 gives for the same situation, plus what PG sends that we don't (position, CONTEXT, name fields, notices). Nothing is lost: every detail DuckDB's errors carry today (suggestions, candidate lists, positions with their length, object names, stack traces) is kept. A message's text changes only where the change adds or corrects information. Every part only gets better.

## Where we are (origin/main f1ad4181cc)

- 6,648 DuckDB throws vs 1,369 `THROW_SQL_ERROR`:

  | Type | Sites |
  |---|---|
  | InternalException | 1,801 |
  | InvalidInputException | 1,430 |
  | BinderException | 1,002 |
  | NotImplementedException | 759 |
  | ParserException | 359 |
  | IOException | 337 |
  | InvalidConfigurationException | 211 |
  | OutOfRangeException | 163 |
  | CatalogException | 112 |
  | ConversionException | 109 |
  | others | ~365 |

- The code is guessed when the error is sent: `iresearch/utils/pg/error_mapping.cpp` maps the exception type, an `error_subtype` tag and substrings of the message to a SQLSTATE. One DuckDB type stands for many PG codes: PG's analyzer (`parse_*.c`, `analyze.c`) raises 35 different codes, all 1,002 `BinderException`s become 42703 unless a substring matches.
- Against PG 18's 5,756 `errcode`/`errmsg` pairs: 112 of our messages have PG's wording, and for 75 of them the type gives a code PG doesn't use ("Date out of range" 22003, PG 22008; "cannot drop columns from view" 42703, PG 42P16). Approximate: compared with the type mapping only.
- Every `TransactionException` is 40001, so "Cannot detach database … outstanding …" and Iceberg's "cannot commit this transaction atomically" tell retry loops to retry something that never succeeds; `transaction_context.cpp:107` turns any commit error into 40001 "Failed to commit: …", even a constraint violation (PG: 23505).
- Tests barely check codes: 20 records in 4 files use `statement error (SQLSTATE)`; the runner checks the code or the message, never both. Records show DETAIL (1,040 lines) and HINT (757), never CONTEXT or the position.
- 156 `THROW_SQL_ERROR` calls have no `ERR_CODE` and send XX000.

### The same 25 statements on PG 18.7 and on serened (psql, `VERBOSITY verbose`)

Same SQLSTATE on all 25: the common paths are right, the wrong codes are in the long tail. The rest differs:

| Statement | PG 18 | serened |
|---|---|---|
| `SELECT nosuchfn(1)` | `function nosuchfn(integer) does not exist`, HINT `No function matches …` | `Scalar Function with name nosuchfn does not exist!` + `Did you mean "nanosecond"?` in the message |
| `SELECT length(1)` | `function length(integer) does not exist`, HINT | the candidate list inside the message, in DuckDB type names |
| `SELECT nosuchcol FROM (SELECT 1 AS a) t` | `column "nosuchcol" does not exist` | `Referenced column "nosuchcol" not found in FROM clause!` + `Candidate bindings: "a"` in the message |
| `SELECT 'abc'::int` | `invalid input syntax for type integer: "abc"`, caret at the literal | `Could not convert string 'abc' to INT32`, caret at `::int` |
| `SELECT 1 / 0` | `division by zero` | `Division by zero in expression (1 // 0). Use TRY(...) …`: the internal `//`, not what was written |
| NOT NULL violation | `null value in column "a" of relation "probe_n" violates not-null constraint`, DETAIL `Failing row contains (null).`, SCHEMA/TABLE/COLUMN NAME | `NOT NULL constraint failed: probe_n.a`, no DETAIL, no names |
| CHECK violation | constraint name, DETAIL `Failing row contains (-1).`, SCHEMA/TABLE/CONSTRAINT NAME | the expression, no row, no names |
| UNIQUE, FOREIGN KEY violation | message and DETAIL, SCHEMA/TABLE/CONSTRAINT NAME | message and DETAIL, no names |
| Error in a SQL function | CONTEXT `SQL function "probe_f" during inlining` | no CONTEXT |
| `DROP TABLE IF EXISTS` missing, `CREATE TABLE IF NOT EXISTS` existing | NOTICE `… does not exist, skipping` / NOTICE 42P07 `… already exists, skipping` | nothing |
| `SET client_min_messages = warning` | hides notices | not enforced; WARNING `accepted for compatibility but is not enforced` on SET and RESET |
| every error | LOCATION (file, line, function) | none |
| server log | every failed statement: ERROR, HINT, STATEMENT | none of them |
| COPY bad value, statement timeout, nested BEGIN, COMMIT/ROLLBACK outside a transaction, aborted transaction, position in the second statement of one Query message | — | same as PG |

## Decisions

- Every site is edited by hand, reading its context; no codemod script.
- The code for a site comes from PG 18's `ereport` for the same situation (REL_18_STABLE 6ab2a39); with no such error in PG, the code PG uses for the closest situation.
- `THROW_SQL_ERROR` without `ERR_CODE` stays allowed: XX000, as PG's `elog(ERROR)` for errors that can't happen.
- Nothing is lost, everything in one PR: codes, positions, name fields, CONTEXT, notices, and the message changes that add or correct information.
- A message keeps its text and shape unless the change adds or corrects information; suggestions and candidate lists stay in the message.

## The PR

Branch `pashaloh/sql-errors` from the latest `origin/main`, worktree `/home/ivanovp/serenedb-enum`, draft PR. A sqllogictest-rs fork PR into its current version branch; the serenedb PR points the gitlink at it. The fork diff is shown before it is pushed.

### Commit 1: the runner checks the code

- An error record checks the code and the message together: `statement error (42P01)` plus the text inline or under `----`; `--override` writes the code. An engine that reports no codes (DuckDB) checks the message alone.
- The compared text stays as it is: no position, CONTEXT or name fields in it. PG and serened parse and bind differently, so positions differ in records both run (pashaloh). Positions, CONTEXT and the name fields are tested in the drivers suite (`tests/drivers/python`), on what a client reads.
- All error records re-recorded with the codes serened sends today, so every later commit's test diff is exactly the codes it changed.
- `any/pg/` files also run against PG 18 (the postgres suite), so PG itself checks our codes. `onlyif duckdb` records stay as they are.

### Commits 2…N: the throw sites, one directory per commit

```cpp
// before
throw BinderException(expr, "Cannot mix values of type %s and %s in BETWEEN clause - an explicit cast is required",
                      input_sql_type.ToString(), lower_sql_type.ToString());
// after
THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION), CURSOR_POS(expr.GetQueryLocation()),
                ERR_MSG("Cannot mix values of type ", input_sql_type.ToString(), " and ",
                        lower_sql_type.ToString(), " in BETWEEN clause - an explicit cast is required"));
```

At each site, in the same edit: the code, the position, the name fields, and the message where it gains or corrects information.

- **Code.** Fixed by definition: internal → no `ERR_CODE` (XX000); not implemented → 0A000. The 156 code-less `THROW_SQL_ERROR`: user-input ones get a code (geo input, the search query parser), internal ones stay. First the codes clients act on, each with a record: 40001/40P01 (retry), 57014 (cancel), 08xxx/57P01 (reconnect), 23505/23503/23502 (ORMs' unique, foreign-key, not-null exceptions).
- **Message.** The text and its shape stay unless the change adds or corrects information. Suggestions ("Did you mean …"), candidate bindings and candidate function lists stay in the message: moved to HINT or DETAIL, clients that show only the message (node-postgres `err.message`, asyncpg `str(e)`) would stop showing them. Changes, each adding or correcting something:
  - Only the added or corrected piece goes into the existing text; the wording stays DuckDB's. `Scalar Function with name nosuchfn does not exist!` becomes `Scalar Function with name nosuchfn(integer) does not exist!`. The name lookup throws before the arguments are bound (`bind_function_expression.cpp:371`, children bound at `:599`), so on that error path the arguments are bound first; as in PG, `SELECT nosuchfn(nosuchcol)` then reports the unknown column, where today it reports the unknown function.
  - The CHECK violation names its constraint (today only the expression): `CHECK constraint "probe_c_a_check" failed on table "probe_c" with expression CHECK((a > 0))`.
  - SQL type names (`integer`, not `INT32` in `Could not convert string 'abc' to INT32`).
  - An expression is quoted as the user wrote it (its source span), not in its rewritten form (`(1 // 0)`).
  - Anything else PG's text tells that ours doesn't, found while going through the sites.
- **DETAIL where there is none.** NOT NULL and CHECK violations get `Failing row contains (…)` as UNIQUE and FOREIGN KEY already have their DETAIL; as in PG, only columns the user may SELECT are printed.
- **Position.** Every error about a piece of the query gets that piece's location, as PG does (651 `errposition` calls: unknown column, table, function, operator; type mismatch; impossible cast; aggregate, window and GROUP BY misuse). About 870 of the 1,002 binder throws have none today. A throw deep in a helper that doesn't have the expression gets it from the caller (`ErrorData::AddQueryLocation`, as `bind_columnref_expression.cpp:127` does). A cast error points at the value being cast, as PG does.
- **Name fields.** `SqlErrorData` gets schema, table, column, data type and constraint, set where PG sets them (PG: `errtable` 11, `errtablecol` 10, `errtablecolname` 2, `errtableconstraint` 18, `errdatatype` 5, `errdomainconstraint` 4: constraint violations above all); the wire sends them as `s t c d n`. Drivers expose them: psycopg `e.diag.constraint_name`, pgjdbc `ServerErrorMessage.getConstraint()`, asyncpg `e.constraint_name`; ORMs use them to say which key failed. DuckDB's own `extra_info` names (`name`, `type`, `schema`, `catalog`) end up here.
- Order: planner/binder; function, core_functions; parser; catalog; main, execution, common; storage; iceberg, parquet, httpfs, postgres, spatial, json, icu and the rest.

### Positions: one mechanism

Today two: DuckDB keeps the position as strings `extra_info["position"]`/`["location"]`; on the PG wire `error_mapping.cpp` turns it into `cursorpos` and the `P` field (psql draws `LINE n: … ^`); for errors returned in a `QueryResult` (HTTP, shell) `ClientContext::ProcessError` → `ErrorData::AddErrorLocation` writes `LINE n: … ^` into the message text. `CURSOR_POS` has no callers, so `THROW_SQL_ERROR` sends no position.

After:

- `SqlErrorData` holds the location: byte offset and length, set at the throw by `CURSOR_POS(location)` or later by `ErrorData::AddQueryLocation` (17 calls).
- PG wire: `P` = characters before the offset + 1, which also fixes the caret for non-ASCII queries.
- HTTP and shell draw `LINE n: … ^^^` from it where they print the error, underlining the whole range as today.

### Context, notices, severity

- **CONTEXT as PG builds it.** PG keeps a stack of context callbacks (`error_context_stack`): each layer registers one, and an error raised under it gets a CONTEXT line from each. Here a frame is an enum (what: SQL function, job) and a `string_view` (its name, owned by the catalog entry or the job for the frame's life), linked to the previous frame through a thread-local pointer: entering a scope is three stores, leaving it one, no allocation; the text is formatted only when an error is built under it. Errors while a SQL function (macro) is expanded get `SQL function "f" …`; a job's errors say which job. Thread-local, so it covers what runs on the thread that entered the scope: binding and planning, as PG gives this context (an inlined function's runtime error has none in PG either). COPY keeps the CONTEXT it already builds where the error is found (`csv_error.cpp:35`, `csv_scan.cpp:615`), identical to PG's.
- **Severity.** `SqlErrorData` gets PG's level for notices (INFO, NOTICE, WARNING). Today the wire picks NOTICE for 00000 and WARNING for any other code (`wire_frames.cpp:428`), so PG's NOTICE 42P07 would go out as WARNING.
- **`client_min_messages`** is enforced as in PG, and its "not enforced" WARNING goes: ORMs and migration tools set it to `warning` to silence notices.
- **Skip notices.** `IF EXISTS` / `IF NOT EXISTS` that skip send PG's NOTICE with PG's text and code per object kind (`table "x" does not exist, skipping` 00000, `relation "t" already exists, skipping` 42P07; PG has 80 such notices). Skip points: serened's catalog (`server/catalog/base_catalog.cpp:380` create, `:395`/`:409` drop), the attached catalogs (Iceberg, ClickHouse), `ATTACH IF NOT EXISTS` (`database_manager.cpp`). Only server code can send a notice today (`ConnectionContext::AddNotice`): the notice queue moves to the `ClientContext`, which DuckDB's code reaches too, and the session drains it as now. A notice macro checks the level against `client_min_messages` before the text is built.

### Logic that depends on DuckDB's exception types

| What | Before | After |
|---|---|---|
| `TRY()`, `TRY_CAST` (`execute_operator.cpp:280`) | catch `ObjectSizeException`, and the types `IsExecutionError` lists: invalid input, out of range, conversion, division by zero | catch `irs::SqlException`; swallow class 22 and 54000 (`docs/reference/limits.md` promises NULL for an over-long string). A site whose code leaves those classes stops being swallowed; the PR lists them. |
| Lenient `current_transaction_invalidation_policy` (`exception.cpp:62`) | binder, catalog, connection, parameter-not-allowed, parser, permission, resource-in-use keep the transaction | classes 42 and 08, and 55006 |
| Database invalidation (`exception.cpp:77`, `client_context_execution.cpp:127`, `:409`) | data-corruption, fatal and internal types invalidate the database | goes: serened sets `disable_database_invalidation = true` (`utils/duckdb_engine.cpp:82`), so it never happens |
| Commit failure (`transaction_context.cpp:107`) | every commit error except internal and non-DuckDB ones becomes `TransactionException("Failed to commit: …")`, 40001 | the error keeps its own code (PG: 23505 at COMMIT) |
| Parameters of unknown type (`planner.cpp:226`, `bind_function_expression.cpp:334`) | `PARAMETER_NOT_RESOLVED` makes the planner re-plan once the types are known | 42P18 |
| Operator extensions (`planner.cpp:231`) | a DuckDB error lets operator extensions try to bind the statement; a non-DuckDB error doesn't | after the conversion every error is ours: the rule comes from what those extensions bind, read before changing it |
| ClickHouse stale cache (`clickhouse_extension.cpp:30`) | a binder error with subtype `COLUMN_NOT_FOUND` clears the ClickHouse cache and rebinds | 42703 |
| Dictionary fallback (`execute_function.cpp:66`) | interrupt, fatal and out-of-memory skip it | 57014, 53200 |
| Interrupt (`catalog.cpp:646`, `:832`, 8 catches) | `catch (const InterruptException &)` | catch `irs::SqlException` with 57014 (cancel and statement timeout) |
| ~90 `catch (XException &)` | catch by DuckDB type | by code; where the catch is control flow, a `Try*` that returns instead (e.g. 21 NotImplemented fallbacks like `clickhouse_scanner.cpp:343` → `TryClickHouseTypeStringToLogicalType`) |
| HTTP errors (`http_exception.hpp`) | status, reason, body and headers ride in `extra_info`; read by the S3 region redirect (`s3_request.cpp:586`), the S3 error body (`s3_request.cpp:437`), throttling (`http_util.cpp:438`), status checks (`httpfs.cpp:1052`, `file_system.cpp:564`, `iceberg_transaction.cpp:480`); Azure puts `status_code` on `IOException` | untouched in this PR: `HTTPException`, its `extra_info`, its readers and its code stay as they are. Nothing tests the S3 region redirect, credential refresh or throttling, so a change there could regress unseen. Later, its own PR with tests: every request returns the failed response instead of throwing |
| `ErrorData` (751 uses) | `ExceptionType type`, `raw_message`, `final_message`, `extra_info`, `exception_ptr` | `SqlErrorData error`, `exception_ptr` |
| HTTP and shell text | `Binder Error: …` prefix | `ERROR 42703: …`: the SQLSTATE where the DuckDB type was |
| `errors_as_json`, shell (`shell.cpp:1717`) | `exception_type`, `exception_message`, `extra_info` keys (`candidates`, `name`, `type`, …) | `sqlstate`, message, detail, hint, context, position, the name fields, `candidates`: every key's information kept |
| ES HTTP (`es/common.cpp:54`) | switch on the code | unchanged; its tests catch a code that changed under it |
| `IOException` (337 throws, 11 catches) | the HTTP retry loop catches it to retry network failures (`http_util.cpp:435`); Azure puts the HTTP status on it; 11 catches take it from any file system, local or remote (e.g. `row_input.cpp:47`) | untouched in this PR, with `HTTPException`: converting it only outside the HTTP code would make those catches handle two kinds of error. Its codes already come from errno as PG's do (58P01, 42501, 53100, else 58030; `docs/reference/postgresql-compatibility/index.md`) |

### Also in this PR

- `F`/`L`/`R` (file, line, function) on every error, from the `std::source_location` `SqlException` keeps; psql shows them as `LOCATION:` in verbose mode.
- The server log gets every failed statement as PG's does by default (`log_min_error_statement = error`): the error, its DETAIL and HINT, the statement; for XX000 also the stack trace (today `exception.cpp:45` captures it and only HTTP and the shell show it).
- A check against PG 18 while working: PG's regression SQL (`src/test/regress/sql`, ~220 files) runs on PG 18 and on serened, and for statements failing on both the codes are compared. A scratch script, not committed; its output needs filtering.

### Performance: nothing slower

- Building an error gets cheaper. Every DuckDB exception turns its message and `extra_info` into a JSON string (`exception.cpp:21`, `Exception::ToJSON`), an internal one also captures a stack trace, and `ErrorData(ex)` parses that JSON back to learn the type. `THROW_SQL_ERROR` is one `absl::StrCat` into a struct.
- `TRY()` re-runs a failing batch row by row and catches each row's error (`execute_operator.cpp:292`): today each failing row builds the JSON and parses it back; after, it reads an int.
- The name fields and the position take values the throw site already has. The failing row is formatted only on a constraint violation, once.
- No message is built that is thrown away: casts keep building their message only when one is asked for (`TRY_CAST` asks for none), binder alternatives cost what they cost today.
- The CONTEXT stack, the only new work on paths without an error, is PG's: push and pop a pointer, no allocation; the text is formatted only when an error is built. COPY keeps one entry per COPY, with the line number it already counts.
- A notice is checked against `client_min_messages` before its text is built, as PG's `errstart` does: a filtered notice costs a comparison.
- The error-building code at each throw site stays out of hot loops: the binary's text size is compared before and after; if it grows, the builder becomes an out-of-line cold function.
- The server log of failed statements is the one new piece of work per failed statement; measured, and its default decided on the numbers.
- Measured before and after, same build, interleaved runs: `TRY` over a million failing rows; statements failing on a unique violation over the wire, per second; prepares with untyped parameters (the "parameter not resolved" re-plan), per second; binary size. The CI Benchmarks run for everything else, when asked.

### Deleted

- The exception classes and `ExceptionType`, except what `HTTPException` and `IOException` need (the `Exception` base, their types, `extra_info`, `ErrorData::ExtraInfo`, their cases in `error_mapping.cpp`); `Exception::InvalidatesTransaction`, `InvalidatesDatabase`, `IsExecutionError`.
- The `error_subtype` tags; `extra_info["position"]`/`["location"]`; `AddErrorLocation` and the rendering in `ProcessError`.
- The guessing in `error_mapping.cpp`: the type mapping and the message-substring checks.

### Tests and checks

- Every changed code, message, position and name field on a path users reach gets a record checking it, existing or new; internal XX000 sites are unreachable by design.
- Only the messages that gain or correct information change in the records; `any/duck` keeps DuckDB's text in the `onlyif duckdb` record; `any/pg` checks ours against PG's.
- Build, the suites covering the change (sqllogic, pgscan, gtests), `pre-commit`. CI only on request.
- Docs: `docs/reference/postgresql-compatibility/index.md` says errors carry PostgreSQL's SQLSTATE, fields and notices, and that `client_min_messages` works; the `TRY` page says what it swallows (class 22 and 54000).

## Implementation order

1. Runner: fork branch `pashaloh/sqlstate-and-message` (6cbbc0a) on `v2026.10.20`; gitlink bump; `test.py --override` over sqllogic and recovery (recovery passes `--override` through `_runner_args`) records today's codes; `check_rerecord.py` (scratchpad) proves only codes were added; the postgres suite then lists the records whose serened code differs from PG's: the first to-do list of wrong codes.
2. `SqlErrorData`: location (offset, length) in place of `cursorpos`; schema, table, column, datatype, constraint; notice level. Macros `CURSOR_POS(location)`, `ERR_SCHEMA`, `ERR_TABLE`, `ERR_COLUMN`, `ERR_DATATYPE`, `ERR_CONSTRAINT`. Wire: `P` in characters, `s t c d n`, `F L R` from the exception's `std::source_location`.
3. `ErrorData` carries a `SqlErrorData` (code always set: from `SqlException`, or mapped from the remaining DuckDB `IOException`/`HTTPException`), keeps `extra_info` and the type only for those two, keeps `exception_ptr`. `AddQueryLocation` sets the location. Control flow by code (TRY, invalidation policy, commit, parameters, operator extensions, ClickHouse rebind, dictionary fallback, interrupts, the catches).
4. LINE rendering for HTTP and the shell from the location; `AddErrorLocation` and `ProcessError`'s rendering go.
5. CONTEXT stack (on-stack frames, thread-local pointer); notices queue on `ClientContext` with level and `client_min_messages`; skip notices; server log of failed statements; failing-row DETAIL.
6. Throw sites, one directory per commit, by hand.
7. Delete the converted exception classes, `ExceptionType` values no one throws, the guessing in `error_mapping.cpp`.
8. Re-record codes; postgres suite clean; drivers tests for positions, CONTEXT and the name fields; docs; performance measurements.

## Size

About 6,280 sites by hand (6,648 throws without the 337 `IOException` and 28 `HTTPException`); at each the code, the position, the name fields and the message where it gains or corrects information. Many sessions.

## Open

- The sqllogictest-rs diff, shown before pushing.
