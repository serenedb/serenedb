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
- Algorithms: `absl::c_*` over `std::ranges` and iterator pairs (`check-banned-calls`); a projection becomes a lambda; `std::ranges` only for what absl lacks (`unique`, `min`, `to`, views). Loops over `std::views` pipelines.
- Strings: `absl::StrCat`/`StrAppend`/`StrJoin`/`StrSplit`, `absl::Substitute` for repeated arguments, `absl::StrFormat`/`FPrintF`/`SNPrintF` for printf-like formatting, `fmt` only where none fits. Never the printf family or `std::format` (`check-banned-calls`; the crash handler's `snprintf` is the exception). No streams.
- Numbers: `fast_float::from_chars`, checking `ec`; never `std::sto*`, `std::from_chars`, `strto*`, `ato*` or the scanf family (`check-banned-calls`).
- `magic_enum` for enum names; `std::span<const T>` over `std::initializer_list<T>` parameters; no RTTI.

## Strings and containers

- A borrowed string is a `std::string_view` (an array a `std::span`); own a `std::string` only when it outlives its source or a C API needs the terminating null.
- A `duckdb::string_t` becomes a view only through its own `AsView()` (`std::string_view`) or `AsBytesView()` (`irs::bytes_view`), and a view becomes a `string_t` only through its constructor (`duckdb::string_t{view}`; a byte view through `irs::ViewCast<char>`): never a conversion helper of our own or an inline `{s.GetData(), s.GetSize()}`.
- Never build a temporary key: absl containers take the `string_view` you have in `find`, `contains`, `operator[]`, `at`, `try_emplace`, `insert_or_assign` and `erase` (`std::map`/`std::set`: [cpp.md](cpp.md)).
- One lookup per key: `try_emplace` or `operator[]`, never `find` and then insert.
- Hash containers are absl's (`irs::containers::FlatHashMap`/`FlatHashSet`, `NodeHashMap` when references must survive inserts), never `std::unordered_*` (`check-banned-calls`) or `std::hash`; `absl::btree_*` over `std::map`/`std::set` unless iterators must survive changes.

## Memory

- Memory is counted through the allocator that obtains it, never charged as an estimate. A statement charges its session, shared and background objects the root.
- Budgets form a tree as short as possible. The root and the sessions are atomic `irs::MemoryBudget`s; an `irs::LocalBudget` is made from one for each piece of work that allocates concurrently with others (a scan worker, a task, a cache, a writer), is used by one thread at a time, and everything that work allocates shares it: arenas, `QueryMemory`/`PlanMemory` and tracked allocators borrow it by reference and never own one. An object several threads fill under its own lock, or one that outlives the work that fills it, gets its own `LocalBudget` from the atomic budget; a `LocalBudget` made from another `LocalBudget` only caps a part at a fixed size.
- Owned bytes and arrays, by what they hold:
  - many values with one lifetime (pushed, frozen, dropped together): an `irs::MemoryArena` over the owner's budget, with `duckdb::string_t` strings and `std::span` arrays (`ArenaAppender` while the count is unknown). Query and plan objects live on their `QueryMemory`/`PlanMemory` and take what they keep from its `Arena()`; what a function needs only while it runs comes from a scope's `auto local = memory.Local();`, which gives its memory back when the scope ends;
  - one term, key or name that is reassigned: `TrackedString`/`TrackedBstring`, whose inline storage keeps short values off the heap;
  - a byte buffer written through `data()` after a resize, or holding large data: `TrackedScratchVector`;
  - any other growable array: `TrackedVector`; a size fixed once allocated: `TrackedUniquePtr<T[]>`.
- Storage is chosen in this order, taking the first that fits: a `TrackedVector` (or `TrackedUniquePtr<T[]>`) of trivially copyable values; an arena with the default `ArenaChunks`; an arena with other `ArenaChunks`; a small untracked heap object only where nothing else works.
- Never a container whose elements carry their own allocator (vectors or maps of tracked strings, vectors of vectors, a vector of tracked pointers): an arena, or one flat array plus offsets.
- No nested allocations: an object that allocates again is held by value in one stable owner (`std::optional`/`std::variant` emplaced in place), never behind a tracked pointer or made in an arena; an arena never holds another arena, nor only one or two values.
- Counting memory never raises it over main: an arena gives memory back only at `Rewind`/`Release`, so what main frees or replaces during its owner's life (a regrown buffer, per-batch scratch, per-segment state, an evicted entry) stays out of long-lived arenas, and an arena's first chunk counts once per arena (per worker, column, segment or block).
- A map or set whose key or value holds a string keeps its strings in an arena (`EmplaceString`). Its table is an arena one (`ArenaFlatHashMap`, `ArenaFlatHashSet`) only when it is filled once and dropped with that arena; one that is cleared or keeps growing while the arena lives takes a tracked table (`containers::TrackedFlatHashMap`), and its strings' arena rewinds when it is cleared.

## Concurrency

- Async code is C++20 coroutines over `yaclib::Future`; no raw threads or callbacks in database logic.
- Locks are `absl::Mutex` (`ReaderLock` for shared access), waiting with `Await`/`LockWhen`; never `std::mutex`, `std::shared_mutex`, `std::condition_variable(_any)` or yield loops.
- Work runs on the existing pools: query work on DuckDB's task scheduler, blocking or background work on `BackgroundScheduler`; the io threads only do socket IO. No new `thread_local`.
- A race only TSan can see (benign by design) uses `duckdb::StoreRacy`/`LoadRacy`/`FillRacy`, atomics only under TSan; a real race gets real atomics with the right ordering.

## Server code

- SereneDB is a fast, good analytical database first and PostgreSQL-compatible second. PostgreSQL is the default direction where nothing else decides: our own errors and the semantics PostgreSQL defines (how a foreign key meets a trigger) follow it. It is never a spec to copy, nor an argument against a feature it lacks. We differ on purpose where its choice is worse, where following it would slow down paths unrelated to the PostgreSQL-only behavior, where the code lives in a dependency, or where matching it costs more than it gives; and we keep designs it doesn't share, such as optimistic MVCC.
- SQL the server issues itself is built with DuckDB's C++ API, not as text. Client SQL is the parser's job: never match or rewrite it as text; patch the parser or transformer.
- An oid never carries meaning in its bits or another object's oid: an object PostgreSQL gives an oid of its own (a constraint, a rule, a row type) gets one allocated, stored with its owner and aliased to it.
- Internal work uses the `ClientContext` already in play, passed as the first parameter; never a new `duckdb::Connection`.
- A new cap or limit is a `SET` variable read through the `Get*Setting` functions of `query/config.h`.
- A name a user sees that SereneDB adds starts with `sdb_`/`SDB_`: a setting, function, system table, storage version, environment variable or file. DuckDB's own system objects take the same prefix (`system_object_prefix`). A name that mirrors one of PostgreSQL's takes its form instead: `POSTGRES`, `postgres` and `PostgreSQL` become `SERENEDB`, `serenedb` and `SereneDB`; `PG` and `pg` become `SDB` and `sdb` (`SERENEDB_HOST_AUTH_METHOD`, `serenedb (SereneDB) 26.11.0`). User-facing text names DuckDB only where it means DuckDB: its database files and storage versions, `read_duckdb`, its extensions.
- Production headers carry no test-only accessors.

## Tests and benchmarks

- gtest: `TEST`, `TEST_F` for shared fixtures, `TEST_P` for parameterized; beside its siblings and named like them, for the behaviour it checks; async tests sync with `yaclib::WaitGroup`.
- Microbenchmarks live in `tests/bench/micro/`, registered with `add_bench(<name>)` and run as `serenedb-bench-micro <name>`.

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
