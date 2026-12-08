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

- Memory is counted through the allocator that obtains it, never charged as an estimate, to the account its caller passes as a `TrackedAllocator`: code never reaches for `irs::gRootBudget` itself. An account is an atomic `irs::SharedBudget`: what a query or statement allocates is charged to its session's (`sdb::search::SessionAccount`), what is shared across sessions (catalog configs, the store, segments and their readers, writers, caches, registries) to `irs::GlobalAccount()`, taken only where such an object is created at the top. Both are the root for now.
- Budgets form a tree as short as possible: an `irs::LocalBudget` is made from its account for each piece of work that allocates concurrently with others (a scan worker, a task, a cache, a writer), is used by one thread at a time, and everything that work allocates shares it: arenas, `QueryMemory`/`PlanMemory` and tracked allocators borrow it and never own one. An object several threads fill under its own lock, or one that outlives the work that fills it, gets its own `LocalBudget` from its account.
- A `TrackedAllocator` is one word and points at either kind of budget: a `LocalBudget` for what one piece of work allocates, an account for memory freed on other threads than the one that allocates it (buffers handed to DuckDB vectors).
- What iresearch allocates itself is counted, including what it takes from DuckDB's default allocator or an uncounted `duckdb::ArenaAllocator`; DuckDB's own memory (its vectors, chunks and buffers) stays on DuckDB's allocators.
- Count by replacing main's types in place and keeping main's structure and lifetimes: `std::vector` becomes `TrackedVector`, `std::unique_ptr` becomes `TrackedUniquePtr`, `std::string` becomes `TrackedString`/`TrackedBstring` (`TrackedScratchVector` for a byte buffer written through `data()` after a resize); a function returns a `TrackedString`. A `std::string` remains only where a DuckDB signature takes or returns one (an object cache key, `GetObjectType()`, a file system path, an exception message). An object with tracked members of its own (a filter, its options, a tokenizer) takes its allocator as its first constructor argument (`irs::MakeTrackedObject`), and its members and the objects it creates use it; a function with nothing to charge in scope takes a `TrackedAllocator` from its caller.
- No container holds elements that own memory of their own: no container of strings, vectors or smart pointers, nor of records (plain data structs) holding one. An object's own members, a `std::array` of them included, may share its allocator, each tracked member keeping a copy. Nested data takes one of these layouts:
  - strings: `duckdb::string_t`, inline up to 12 bytes; a longer one's bytes come from the container's allocator (`TrackedAllocate`, freed by `TrackedFree`), and `containers::TrackedStrings` frees them on erase, clear and destruction. A string built for a container is built in place, in a `containers::OwnedString`, and handed over without a copy, as main moves it; only bytes the container doesn't own yet are copied. A hash table keyed by strings hashes them with abseil (`StringKeyHash`);
  - rows that are frozen, or filled one after another: `containers::FlatRows`, one flat array of values plus row ends;
  - rows that change after they are built (appended in any order, inserted into, freed): `containers::TrackedBuffer`, which holds no allocator, grows through its owner's and is freed by it;
  - objects with behaviour of their own (a writer, an inverter, a reader, an iterator): in place, in a `containers::StableVector` (`reserve` when the count is known up front), or a `containers::Fixed` when their count is known and an arena holds them (`std::optional` when one is dropped early); their own members follow these rules in turn. Never a `std::deque` where main has none: it allocates 16 slots for the first large object. A polymorphic object (a tokenizer, a filter, a term predicate, a plan node) and a shared one stay behind an owning pointer.

  A single pointer that owns an object holding its own allocator is a `TrackedOwnedPtr`, which frees through the object's `get_allocator()`.
- A polymorphic object our code owns (a tokenizer, a filter, a scorer, a term predicate) is held by an `irs::TrackedUniquePtr` to its base, made with `irs::MakeTrackedUnique` or `irs::MakeTrackedObject` on the caller's allocator; a shared object is made with `irs::MakeTrackedShared`, which charges its control block too, or shared later with `irs::ShareTracked`. An object DuckDB owns and deletes (a block, a buffer or auxiliary-data holder, an object-cache entry, a task) derives from `irs::Counted` and is made with `new (alloc) T(...)`, which records the account it is freed to. Shared and DuckDB-owned objects outlive the work that makes them and are freed on any thread, so all three charge the account behind the allocator they are given, never its `LocalBudget`.
- An `irs::ArenaAllocator` only for:
  - an uncounted DuckDB arena that main uses inside iresearch, in the same place and with the same lifetime;
  - query and plan objects, on `QueryMemory`/`PlanMemory`;
  - a frozen graph of objects of different types, built once and dropped together (reader trees, compiled phrases, frozen dictionaries);
  - many temporaries of one function: a scoped `ArenaAllocator local{memory.Account()};`.

  Never an arena for what is freed, evicted or regrown one at a time, and never several arenas rotated to emulate that.
- An arena only hands out bytes and never runs destructors. An object in an arena whose destructor does something is owned by an `ArenaUniquePtr` (`MakeArenaUnique`), a `containers::Fixed` or a member of an object that is, and every owner dies before its arena rewinds or is released; a trivially destructible one is placed with `ArenaNew`. A polymorphic base owned through `ArenaUniquePtr` has a virtual destructor.
- Counting memory never raises it over main: what main frees or replaces during its owner's life (a regrown buffer, an evicted entry, a dropped block) is freed then too, and an arena's first chunk counts once per arena.
- A map or set whose key or value holds a string keeps its strings in an arena only when the table is filled once and dropped with that arena (`ArenaFlatHashMap`, `ArenaFlatHashSet`); a table that is cleared or keeps growing is a tracked one (`containers::TrackedFlatHashMap`) whose `duckdb::string_t` keys take their bytes from its allocator, freed as entries leave.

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
