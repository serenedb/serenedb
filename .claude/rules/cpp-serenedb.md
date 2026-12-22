---
paths:
  - "server/**"
  - "iresearch/**"
  - "tests/**"
  - "examples/**"
---

# Our C++

Naming is in `.clang-tidy` (clangd shows it), formatting and include order in `.clang-format`. The pre-commit checks named below run on this code only. Style nits don't block a PR; the "never" rules do.

## The code from DuckDB

DuckDB and its extensions are part of `iresearch/`, and their code is our code now: no fork, no second style, nothing that has to stay close to upstream. Step by step all of it gets rewritten as our own. The excludes at the top of `.pre-commit-config.yaml` name the directories and files that still wait for it, and they only shrink.

- Every rule here holds for it too. "DuckDB does it this way" never justifies a slow path, a wrapper, a name or a second implementation.
- What you change there leaves as our code, with our types, containers, errors and names. That is the function or class you work on, not the file around it: a larger rewrite is a PR of its own.
- Its wrappers and aliases of `std` types (`duckdb::vector`, `unique_ptr`, `make_uniq`, `string`, `mutex`, ...) are gone; its own types are used only where its APIs take them.
- A bug in it is fixed here. Look first whether upstream DuckDB has fixed it, and port that fix. Upstream's newer work is ported by theme, one issue each ([the list](https://github.com/serenedb/serenedb/issues/3266)): as our code, with its tests, and the PR names the upstream commits.
- In those issues an unticked item is to do. Tick it when work starts and name the PR; once it is merged, or found not needed, move it to the issue's collapsed Done comment.
- The lists are extended mechanically, from git: every upstream change after our fork points, on main and the release branches (not release-only work), including the upstreams of the libraries DuckDB bundled. What we already have goes straight to Done; code we dropped together with its tests is not tracked.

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
- `Type var;` for a class type with a default constructor, never `Type var{};`; scalars, pointers and trivial aggregates get an initializer, except a buffer that is filled next. Braced init over parentheses and `make_pair`, designated initializers for aggregates, `emplace_back` with aggregate members positionally, trailing commas in multi-line initializer lists and enums.
- A value chosen by a `switch` or an `if`/`else` chain is a `const` initialized by an immediately invoked lambda that returns from each branch (`const auto name = [&] -> std::string_view { switch (type) { ... } }();`), never a variable declared first and assigned in every branch.
- `template <typename T>`, never `class` (`fix-template-typename`); `static_assert` over concepts unless an overload set needs constraints; no SFINAE; an `auto` parameter when the type needs no name.
- A const/non-const accessor pair is one deducing-`this` template.
- No function that only passes a call on, and no constant or `using` that only renames: write the call, the value, the type.
- `[[nodiscard]]` on guards, awaitables and results a caller must check; `noexcept` on destructors and moves, elsewhere only when truly non-throwing.

## Values and errors

- Pointers, smart pointers and `std::optional` test as booleans (`if (p)`, `if (!opt)`) and dereference with `*`; never `!= nullptr`, `has_value()` or `value()`.
- `std::optional` only where no value can mean "none": an empty vector or a null pointer usually can.
- `std::unique_ptr` for ownership, `std::shared_ptr` only for real shared ownership, `make_unique`/`make_shared`; no raw owning pointers; references where ownership doesn't matter; no `&&` for trivially copyable types.
- Errors are `THROW_SQL_ERROR` (`check-no-raw-throw` rejects any other `throw` in `server/` except a rethrow, `irs::SqlException` and `duckdb::NotImplementedException`).
- Cleanup on every way out is an `absl::Cleanup` declared before the call, never `catch (...) { Clean(); throw; }`.
- `SDB_ASSERT(cond)`, without a message, states an invariant, also where a comment would; `SDB_ENSURE`/`SDB_VERIFY` only for guarantees that are hard to see locally. A condition that can really fail gets real handling. Its condition has no side effects: only `SDB_DEV` builds evaluate it, so work done inside it silently vanishes from release builds.

## Libraries

- What a library has is used, not rewritten ([cpp.md](cpp.md), "One implementation"). The exception is `iresearch/utils/startup.cpp`, the entry point of every binary that links iresearch (`-e SdbStart`): it checks that the CPU has what the rest of the binary is built for, and records the newer extensions kernels are chosen by, before any other code runs, glibc's own startup, its first `malloc` and every static initializer included, so it is built for the baseline CPU and makes raw system calls, never calling libc, a library or an inline function another file may have built for the newer CPU.
- Algorithms: `absl::c_*` over `std::ranges` and iterator pairs (`check-banned-calls`); a projection becomes a lambda; `std::ranges` only for what absl lacks (`unique`, `min`, `to`, views). Loops over `std::views` pipelines.
- Strings: `absl::StrCat`/`StrAppend`/`StrJoin`/`StrSplit`, `absl::Substitute` for repeated arguments, `absl::StrFormat`/`FPrintF`/`SNPrintF` for printf-like formatting, `fmt` only where none fits. Never the printf family or `std::format` (`check-banned-calls`; the crash handler's `snprintf` is the exception). No streams.
- Numbers: `fast_float::from_chars`, checking `ec`; never `std::sto*`, `std::from_chars`, `strto*`, `ato*` or the scanf family (`check-banned-calls`).
- Enum names are `magic_enum`'s, which sees values from -128 to 255: a name other than the enumerator's, a wider range or flags is a `magic_enum::customize` specialization beside the enum, and another spelling `EnumFromString` accepts goes in the enum's `kEnumAliases`.
- `std::span<const T>` over `std::initializer_list<T>` parameters; no RTTI.

## Strings and containers

- A borrowed string is a `std::string_view` (an array a `std::span`); own a `std::string` only when it outlives its source or a C API needs the terminating null.
- A `duckdb::string_t` becomes a view only through its own `AsView()` (`std::string_view`) or `AsBytesView()` (`irs::bytes_view`), and a view becomes a `string_t` only through its constructor (`duckdb::string_t{view}`; a byte view through `irs::ViewCast<char>`): never a conversion helper of our own or an inline `{s.GetData(), s.GetSize()}`.
- Never build a temporary key: absl containers take the `string_view` you have in `find`, `contains`, `operator[]`, `at`, `try_emplace`, `insert_or_assign` and `erase` (`std::map`/`std::set`: [cpp.md](cpp.md)).
- One lookup per key: `try_emplace` or `operator[]`, never `find` and then insert.
- Hash containers are absl's (`irs::containers::FlatHashMap`/`FlatHashSet`, `NodeHashMap` when references must survive inserts), never `std::unordered_*` (`check-banned-calls`) or `std::hash`; `absl::btree_*` over `std::map`/`std::set` unless iterators must survive changes.
- A type that serves as a key hashes itself: `AbslHashValue` adds everything its `==` compares to the one state it is given, with `combine_unordered` where the order doesn't count. A separate hash or equality struct exists only where a table compares differently than `==`, and it returns `absl::TableHash`: `absl::Hash` and `absl::HashOf` called directly give the hash that is the same in every process, which a lookup waits longer for. A finished hash goes into another hash only when it is kept and used again.

## Concurrency

- Async code is C++20 coroutines over `yaclib::Future`; no raw threads or callbacks in database logic.
- Locks are `absl::Mutex` (`ReaderLock` for shared access), waiting with `Await`/`LockWhen`; never `std::mutex`, `std::shared_mutex`, `std::condition_variable(_any)` or yield loops.
- Work runs on the existing pools: query work on DuckDB's task scheduler, blocking or background work on `BackgroundScheduler`; the io threads only do socket IO. No new `thread_local`.
- A race only TSan can see (benign by design) uses `duckdb::StoreRacy`/`LoadRacy`/`FillRacy`, atomics only under TSan; a real race gets real atomics with the right ordering.

## Engine code

- Vectors: one `Vector` per batch holds data and validity; a vector carries its size (no separate `count`; a writer sets child cardinality); a vector reused across calls is reset first; a table function emits at most `STANDARD_VECTOR_SIZE` rows per call, straight into its output; never `Flatten` or per-cell `GetValue` on hot paths, read through `UnifiedVectorFormat`; JSON is `VARCHAR` with the `JSON` alias, so dispatch on the full type.
- Internal bulk reads consume vectors inside the pipeline (a table function), never materialize and `Fetch`.
- The file formats engine in `iresearch/formats/` takes over one format after another (CSV, JSON, ...): it replaces DuckDB's reader, sniffer scanners and writer instead of changing them. It reaches parity on DuckDB's tests for that format, then DuckDB's implementation is deleted in the same change; a test whose expectation changes on purpose is changed there, with its reason in the pull request.
- A format's library (simdjson, cmark-gfm, ...) does only what really differs between formats: parsing that format's grammar. Everything else is the engine's shared code, optimized once for every format: reading and splitting the input, field values to types and back, both renderings, nulls and errors, pushdown, lookups, sniffing and writing.

## Server code

- SereneDB is a fast, good analytical database first and PostgreSQL-compatible second. PostgreSQL is the default direction where nothing else decides: our own errors and the semantics PostgreSQL defines (how a foreign key meets a trigger) follow it. It is never a spec to copy, nor an argument against a feature it lacks. We differ on purpose where its choice is worse, where following it would slow down paths unrelated to the PostgreSQL-only behavior, where the code lives in a dependency, or where matching it costs more than it gives; and we keep designs it doesn't share, such as optimistic MVCC.
- SQL the server issues itself is built with DuckDB's C++ API, not as text. Client SQL is the parser's job: never match or rewrite it as text; patch the parser or transformer.
- A name the client wrote resolves once, and its privileges are checked there: through the binder's `entry_retriever` (`input.binder` in a bind), which checks schema USAGE and CONNECT on another database, or, outside a binder, a `duckdb::CatalogEntryRetriever` on the context, which holds the acting role. What binds after the lookup (a DML target's entry, a COPY format's bind, an error message) reads the entry it found, through the binding or the bind input (`CopyFromFunctionBindInput::table`), never by looking the name up again.
- A catalog lookup states its check as its first argument: the retriever's take the `AclMode` the statement needs (`AclMode::NoRights` when visibility is all it needs), and `Catalog`'s take `NoCheck`, for internal lookups no statement's name reaches. `Catalog`'s forms without `NoCheck` are deprecated: new and changed lines state the check, untouched lines keep their call.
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
- **A setting:** define it in `server/query/config_variables.cpp` and document it in its group's table under All settings in `docs/reference/settings.md`.
- **A serened flag:** `python3 tests/drivers/python/cli_help.py override --bin <build>/bin/serened` regenerates the CLI reference the docs render.
- **What pg_catalog and information_schema support:** update `docs/reference/system-catalogs/pg-catalog.md`; a test generated from it checks its claims.
- **A type mapping in `iresearch/pg/types/mapping.cpp`:** update `docs/reference/postgresql-compatibility/data-types.md`, then run `python3 scripts/generate_pg_catalog.py`.
- **The code generated from specs** (settings, the function headers and lists, metrics, serialization, the PEG grammar and its transformer wrappers, Iceberg's REST objects, the TPC constants): change the spec or its generator under `scripts/codegen/`. The build generates it into the build directory, and it is never committed. A generated part of a hand-written file is a `.gen.inc` file it includes.
- **Generated tables:** the unicode tables come from `scripts/generate_unicode_tables.py`; `third_party/postgres-cmake/` and `server/pg/catalog/generated/` from `scripts/generate_pg_catalog.py`, which reads PostgreSQL's catalog sources in the `third_party/postgres` submodule. `third_party/postgres-cmake/` holds what comes from PostgreSQL, at the paths the including code spells, and is on the include path beside the tree.
- **Anything written to disk:** [storage.md](storage.md).
