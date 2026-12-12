---
paths:
  - "server/**"
  - "iresearch/**"
  - "tests/**"
  - "examples/**"
---

# Our C++

Naming is in `.clang-tidy` (clangd shows it), formatting and include order in `.clang-format`. The pre-commit checks named below run on this code only. Style nits don't block a PR; the "never" rules do.

## Files

- Headers: `#pragma once`; `.h` in `server/` and `tests/server/`, `.hpp` in `iresearch/` and `tests/iresearch/`, either in `server/connector/` (`check-cpp-extensions`); `.tpp` for template implementations.
- Every file starts with the license block, copied from a sibling (`check-disclaimer`).
- Code lives in its real namespace, never the global one; no `using namespace`; namespace aliases and `using enum` only in sources; one anonymous namespace instead of `static` functions.
- `constexpr` over `const`; `constinit`, a function-local static or an `inline static` against static-init order problems.
- No pimpl, except over several library backends; no manual template instantiation in a `.cpp`; `inline` only for linkage (`IRS_FORCE_INLINE` for a hint). Templates and inlining cost icache and build time: use them where they pay.

## Types and functions

- Sized integer types (`int32_t`, `uint64_t`) and sized enums (`enum class Foo : uint8_t`).
- Structs over `std::pair`/`std::tuple`; structs fully public, classes with private members; free functions over member functions on structs; no friends; the constructor does the work, never an init function; explicit constructors.
- Overrides are `final`, not `override`.
- Leading return types, a trailing one only where the leading form can't be written; one-line methods in the header; no default arguments on virtual functions (they bind statically).
- `Type var;` for a class type with a default constructor, never `Type var{};`; scalars, pointers and trivial aggregates get an initializer. Braced init over parentheses and `make_pair`, designated initializers for aggregates, `emplace_back` with aggregate members positionally, trailing commas in multi-line initializer lists and enums.
- A value chosen by a `switch` or an `if`/`else` chain is a `const` initialized by an immediately invoked lambda that returns from each branch (`const auto name = [&] -> std::string_view { switch (type) { ... } }();`), never a variable declared first and assigned in every branch.
- `template <typename T>`, never `class` (`fix-template-typename`); `static_assert` over concepts unless an overload set needs constraints; no SFINAE; an `auto` parameter when the type needs no name.
- A const/non-const accessor pair is one deducing-`this` template.
- `[[nodiscard]]` on guards, awaitables and results a caller must check; `noexcept` on destructors and moves, elsewhere only when truly non-throwing.

## Values and errors

- Pointers, smart pointers and `std::optional` test as booleans (`if (p)`, `if (!opt)`) and dereference with `*`; never `!= nullptr`, `has_value()` or `value()`.
- `std::optional` only where no value can mean "none": an empty vector or a null pointer usually can.
- `std::unique_ptr` for ownership, `std::shared_ptr` only for real shared ownership, `make_unique`/`make_shared`; no raw owning pointers; references where ownership doesn't matter; values on the stack over the heap; no `&&` for trivially copyable types.
- Errors are `THROW_SQL_ERROR` (`check-no-raw-throw` rejects any other `throw` in `server/` except a rethrow, `irs::SqlException` and `duckdb::NotImplementedException`).
- Cleanup on every way out is an `absl::Cleanup` declared before the call, never `catch (...) { Clean(); throw; }`.
- `SDB_ASSERT(cond)`, without a message, states an invariant, also where a comment would; `SDB_ENSURE`/`SDB_VERIFY` only for guarantees that are hard to see locally. A condition that can really fail gets real handling. Its condition has no side effects: only `SDB_DEV` builds evaluate it, so work done inside it silently vanishes from release builds.

## Libraries

- Never reimplement what abseil, `server/utils/`, `iresearch/utils/` or DuckDB has: use, extend or patch it. No pass-through wrappers around a library call.
- Algorithms: `absl::c_*` over `std::ranges` and iterator pairs (`check-banned-calls`); a projection becomes a lambda; `std::ranges` only for what absl lacks (`unique`, `min`, `to`, views). Loops over `std::views` pipelines. A container filled from another is a `std::views::transform` piped into `std::ranges::to`, never a `for_each` that pushes into it.
- Strings: `absl::StrCat`/`StrAppend`/`StrJoin`/`StrSplit`, `absl::Substitute` for repeated arguments. `absl::StrCat` over `absl::StrFormat`: zero-padded and hex numbers through `absl::Dec`/`absl::Hex`, widths as `std::string(n, ' ')` pieces; `absl::StrFormat`/`FPrintF`/`SNPrintF` only for what `StrCat` can't print, such as float precision; `fmt` only where none fits. Never the printf family or `std::format` (`check-banned-calls`; the crash handler's `snprintf` is the exception). No streams.
- Numbers: `fast_float::from_chars`, checking `ec`, or `absl::from_chars` where hexadecimal floats (`0x1A`) parse as `strtod` read them; never `std::sto*`, `std::from_chars`, `strto*`, `ato*` or the scanf family (`check-banned-calls`).
- `magic_enum` for enum names; `std::span<const T>` over `std::initializer_list<T>` parameters; no RTTI.

## Strings and containers

- A borrowed string is a `std::string_view` (an array a `std::span`); own a `std::string` only when it outlives its source or a C API needs the terminating null. A function that only reads a string takes a view, so no caller writes `std::string(...)` to call it. A local or parameter that only reads is declared a view where it comes from, so slicing it needs no `std::string_view(x)`; that cast is left for slicing a string the code owns (a member, a map key, a just-built result, one kept for a C API or NUL-terminated reads). A `?:` that picks a view names the type once, on its empty or constant branch (`cond ? name : std::string_view {}`), never by casting the value; with both branches untyped, a literal against a `std::string` yields a temporary `std::string`, which a view outlives.
- A string is built in one call: one `absl::StrCat`/`StrAppend` per finished string, optional parts as conditional arguments, a list through `absl::StrJoin` with a formatter (an empty separator is fine); never `+`/`+=` chains, a `StrCat` followed by more appends, or a `StrCat` into a temporary that is copied or concatenated again. A number becomes text through `absl::StrCat(x)`, also where a view is expected: its digits fit the string's inline buffer, so it does not allocate.
- A string emptied for reuse is `clear()`ed, which keeps its buffer, never assigned `std::string()` or `{}`.
- A `duckdb::string_t` becomes a view only through its own `AsView()` (`std::string_view`) or `AsBytesView()` (`irs::bytes_view`), and a view becomes a `string_t` only through its constructor (`duckdb::string_t{view}`; a byte view through `irs::ViewCast<char>`): never a conversion helper of our own or an inline `{s.GetData(), s.GetSize()}`.
- Never build a temporary key: absl containers take the `string_view` you have in `find`, `contains`, `operator[]`, `at`, `try_emplace`, `insert_or_assign` and `erase` (`std::map`/`std::set`: [cpp.md](cpp.md)).
- One lookup per key: `try_emplace` or `operator[]`, never `find` and then insert.
- Hash containers are absl's (`irs::containers::FlatHashMap`/`FlatHashSet`, `NodeHashMap` when references must survive inserts), never `std::unordered_*` (`check-banned-calls`) or `std::hash`; `absl::btree_*` over `std::map`/`std::set` unless iterators must survive changes.

## Concurrency

- Async code is C++20 coroutines over `yaclib::Future`; no raw threads or callbacks in database logic.
- Locks are `absl::Mutex` (`ReaderLock` for shared access), waiting with `Await`/`LockWhen`; never `std::mutex`, `std::shared_mutex`, `std::condition_variable(_any)` or yield loops.
- Work runs on the existing pools: query work on DuckDB's task scheduler, blocking or background work on `BackgroundScheduler`; the io threads only do socket IO. No new `thread_local`.
- A race only TSan can see (benign by design) uses `duckdb::StoreRacy`/`LoadRacy`/`FillRacy`, atomics only under TSan; a real race gets real atomics with the right ordering.

## Server code

- SereneDB is a fast, good analytical database first and PostgreSQL-compatible second. PostgreSQL is the default direction where nothing else decides: our own errors and the semantics PostgreSQL defines (how a foreign key meets a trigger) follow it. It is never a spec to copy, nor an argument against a feature it lacks. We differ on purpose where its choice is worse, where following it would slow down paths unrelated to the PostgreSQL-only behavior, where the code lives in a dependency, or where matching it costs more than it gives; and we keep designs it doesn't share, such as optimistic MVCC.
- SQL the server issues itself is built with DuckDB's C++ API, not as text. Client SQL is the parser's job: never match or rewrite it as text; patch the parser or transformer.
- A name the client wrote resolves once, by the binder's rule in [cpp-duckdb.md](cpp-duckdb.md): through a binder's `entry_retriever` (`input.binder` in a bind) or, outside a binder, a `duckdb::CatalogEntryRetriever` on the context, which holds the acting role; a callback the binder calls after its lookup reads the entry it found (`CopyFromFunctionBindInput::table`).
- An oid never carries meaning in its bits or another object's oid: an object PostgreSQL gives an oid of its own (a constraint, a rule, a row type) gets one allocated, stored with its owner and aliased to it.
- Internal work uses the `ClientContext` already in play, passed as the first parameter; never a new `duckdb::Connection`.
- A new cap or limit is a `SET` variable read through the `Get*Setting` functions of `query/config.h`.
- A name a user sees that SereneDB adds starts with `sdb_`/`SDB_`: a setting, function, system table, storage version, environment variable or file. DuckDB's own system objects take the same prefix (`system_object_prefix`). A name that mirrors one of PostgreSQL's takes its form instead: `POSTGRES`, `postgres` and `PostgreSQL` become `SERENEDB`, `serenedb` and `SereneDB`; `PG` and `pg` become `SDB` and `sdb` (`SERENEDB_HOST_AUTH_METHOD`, `serenedb (SereneDB) 26.11.0`). User-facing text names DuckDB only where it means DuckDB: its database files and storage versions, its extensions.
- Production headers carry no test-only accessors.

## Tests and benchmarks

- gtest: `TEST`, `TEST_F` for shared fixtures, `TEST_P` for parameterized; beside its siblings and named like them, for the behaviour it checks; async tests sync with `yaclib::WaitGroup`. Every suite links into `serenedb`, so a test suite's name is used by one of its test commands only (`tests/server/`, `tests/iresearch/` or the re2 fork's).
- Microbenchmarks live in `tests/bench/micro/`, registered with `add_bench(<name>)` and run as `serenedb bench-micro <name>` in a build with `SDB_BENCH_MICRO`.

## When you change ...

- **A new C++ file:** add it to its target in the nearest `CMakeLists.txt` (`scripts/find_unused_sources.py` lists the files nothing builds).
- **A new template instantiation** (a query kind, phrase match, input type, deletion-mask kind, codec): add a value to its `sdb_instantiation_axis`, or a new `sdb_instantiate` over the axes it varies on, in its target's `CMakeLists.txt` (`cmake/SereneDBUtils.cmake`); never a hand-written `.cpp` per instantiation or a macro list.
- **A runtime choice between template arguments:** `Resolve(value, f)` over an axis from `iresearch/utils/dispatch.hpp` (a `bool`, an enum, or your own axis with `Of` and `Call`); never a hand-written switch or if-chain that calls a template. The lambda is `IRS_FORCE_INLINE` where it runs during execution (per block, doc, batch or value), plain in one-time paths such as plan building and factories.
- **A setting:** define it in `server/query/config_variables.cpp` and document it in the table in `docs/configuration/overview.md`.
- **A serened flag:** `python3 tests/drivers/python/cli_help.py override --bin <build>/bin/serened` regenerates the CLI reference the docs render.
- **What pg_catalog and information_schema support:** update `docs/compatibility/system-table-compatibility.md`; a test generated from it checks its claims.
- **A type mapping in `server/pg/types/mapping.cpp`:** update `docs/compatibility/data-type-compatibility.md`, then run `python3 scripts/generate_pg_catalog.py`.
- **Generated tables:** the unicode tables come from `scripts/generate_unicode_tables.py`; `server/pg/catalog/generated/` from `scripts/generate_pg_catalog.py`, which reads PostgreSQL's catalog sources in the `third_party/postgres` submodule.
- **Anything written to disk:** [storage.md](storage.md).
