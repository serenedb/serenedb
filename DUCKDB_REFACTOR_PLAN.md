# Rewriting the code from DuckDB to our rules

## Why this list exists

While removing DuckDB's enum code generation in favor of `magic_enum` (serenedb/serenedb#3275, December 2026), every call site we touched showed the same thing: the code from DuckDB in `iresearch/` still follows DuckDB's conventions, not ours. It builds strings with `+` chains, `to_string` and streams; it formats through its own printf (`StringUtil::Format`); it takes `const string &` where a view is enough; it lower-cases copies to compare names; it parses numbers with `strto*`.

`.claude/rules/cpp-duckdb.md` says to write that code like our own (`cpp-serenedb.md`), and we convert it step by step. This list is the plan for those steps. It was drafted while finishing #3275 and parked until that PR lands. It is not part of #3275.

## How it is enforced: directories graduate from the exclude list

pre-commit skips the DuckDB directories entirely (the top-level `exclude` in `.pre-commit-config.yaml`). That is why `check-banned-calls`, clang-format and the naming checks never fire there, although `check-banned-calls` is declared for `iresearch/`.

So each step cleans one directory, or one subsystem across directories, and then removes the cleaned directory from that `exclude` list. From then on the hooks keep it clean, and each cleanup is one PR.

Open question before the first graduation: `check-disclaimer` wants our license block, but these files carry DuckDB's header (DuckDB is MIT). Either the hook learns to accept DuckDB's header, or someone decides on relicensing.

## The refactors, highest payoff first

Counts come from `git grep` over `iresearch/` minus IResearch's own `analysis`, `index`, `search`, `store` and `utils`, measured on 2026-12-10. Re-measure before starting a step.

| # | Refactor | Size | What it buys |
|---|---|---|---|
| 1 | Replace DuckDB's own printf (`StringUtil::Format` and the formatting behind every `throw XException("…%s…", args)`, `ExceptionFormatValue`) with `absl::StrFormat`. Custom types (`LogicalType`, `Identifier`, `Value`, `SQLIdentifier`) get `AbslStringify`. | 727 direct `StringUtil::Format` calls in 256 files, plus every formatted throw | Format/argument mismatches become compile errors, and the formatter and `ExceptionFormatValue` get deleted. One design change; most call sites compile unchanged and the compiler lists the rest. |
| 2 | Borrowed strings: `const string &` parameters become `std::string_view` where the function only reads them, and `string` taken by value and moved where it keeps them. | 2,759 in 700 files | Removes the temporary string at every call that passes a literal or a view. Go subsystem by subsystem: catalog and binder lookups, functions, file paths, settings. |
| 3 | Case-insensitive compares that lower-case a copy first (`StringUtil::Lower`/`Upper`) become `StringUtil::CIEquals` or case-insensitive maps. | 300 in 142 files (parser 26, iceberg 16, function 13, common 13, main 10, planner 9) | One allocation fewer per name lookup at bind time. |
| 4 | String building: `+`/`+=` chains, `to_string`, streams, `StringUtil::Join`/`Split` become `absl::StrCat`/`StrAppend`/`StrJoin`/`StrSplit` (`StrSplit` yields views). | `+` concatenation 1,236 lines in 382 files; `+=` literal appends 1,261 in 237; `to_string` 458 in 194; streams 86 in 34; `Join` 158 in 92; `Split` 81 in 43 | Mostly SQL text, EXPLAIN, errors and logs, so the runtime gain is likely small; the main win is code in our style. Estimated to matter most in `ToString`, which the binder calls to name unaliased SELECT columns. |
| 5 | The 12 remaining hand-written enum-to-name switches (`CatalogTypeToString`, `CompressionTypeToString`, `ExpressionTypeToString`, `ExpressionClassToString`, `LogicalOperatorToString`, `PhysicalOperatorToString`, `OptimizerTypeToString`, `TypeIdToString`, `VectorTypeToString`, `StatementTypeToString`, and 3 in `iceberg/core/metadata/manifest/`) become `magic_enum::enum_name`, with `magic_enum::customize` where the text differs from the enumerator. | 12 functions | Finishes what #3275 started. |
| 6 | Number parsing and printf: `std::sto*`/`strto*`/`ato*` become `fast_float::from_chars` with real error handling, and the printf family becomes absl. | 163 lines in 58 files (27 of them the TPC-DS generator, 11 iceberg) and 118 lines in 32 files | Our banned-call rules, applied. |
| 7 | `std::` algorithms become `absl::c_*`, `std::mutex`/condition variables become `absl::Mutex` with `Await`, `std::` containers become absl or `irs::containers`. | 226 lines in 138 files, 49 in 9, 40 in 17 | Our remaining library rules, applied. |

## Suggested order

1. #5, as its own small PR right after #3275.
2. #1: the biggest correctness gain from a single design change.
3. #2 and #3 together, subsystem by subsystem, since they touch the same lookup paths.
4. #4, #6 and #7 per directory, each ending with that directory leaving the pre-commit `exclude` list.

Mechanical commits (renames, clang-format of a graduating directory) stay separate from semantic ones, so a reviewer can skip the former.
