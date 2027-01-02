---
paths:
  - "server/**"
  - "iresearch/**"
  - "tests/**"
  - "examples/**"
  - "third_party/**"
---

# C++

Two kinds of code, with these rules in common: our own (`server/`, `iresearch/`, `tests/`, `examples/` and the in-tree parts of `third_party/`: [cpp-serenedb.md](cpp-serenedb.md)) and the submodules ([cpp-third-party.md](cpp-third-party.md)).

- C++26 everywhere, forks included (the LLVM runtimes excepted): use the standard's facilities directly, never test the language version.
- One toolchain: clang with our own libc++, later our own libc too. Use what they offer directly (attributes, builtins, vector extensions) and patch libc++ where it falls short. Our code has no `#ifdef`, fallback or workaround for another compiler, another standard library or an older version of them: delete the ones you meet.
- Fix a problem where it is. Every submodule is ours to patch, so a dependency's bug or gap is fixed in the dependency, never worked around in its callers.
- Upstream behaviour that our faster code dropped on purpose isn't brought back, neither in a submodule nor in the code from DuckDB: an upstream test that pins it changes to ours.
- Our libc++ defaults `std::map`/`std::set` to `std::less<>`: their lookups (`find`, `contains`, `count`, `lower_bound`, `upper_bound`, `equal_range`) take the key you have, never a temporary; `operator[]`, `at`, `try_emplace` and `erase` still need a `key_type`.
- Formatting comes from each code's own tooling, never by hand: pre-commit for our code, a submodule's own `.clang-format` where it has one.
- Generated files change only through their generator. What a checkout can generate in a moment, the build generates, and it is never committed. The rest is committed in a `third_party/<name>-cmake` of its own, with a record of what it was made from, so that pre-commit fails when someone forgets to regenerate it ([third_party/README.md](../../third_party/README.md), "Generated code"): never beside hand-written files, never with a hook of its own.
- A check of single files is a function of `scripts/check_sources.py`, which reads each file once for all of them: never a hook of its own either. A check of the whole tree finds its files with `files_with` (`scripts/sources.py`).
- No forward declarations to avoid an include: include the header that defines the type.
- A header changes nothing for the code after it: it saves the setting a `#pragma` changes and restores it at its end.
- A hook, virtual function, field, setting or mode arrives with the code that uses it; a setting nothing reads anymore is deleted.
- A server file is checked where it is opened: every open asks `ClientContext::CheckFileAccess` for `pg_read_server_files` or `pg_write_server_files`. `check-server-file-checks` rejects testing membership in those roles by hand outside the places it lists, which name a file without opening it.
- Test code isn't refactored unasked: what it covers matters, its style much less.

## One implementation

- Every piece of logic exists once: an algorithm, a conversion, a check, a decision, a message. Search the whole tree before writing one: abseil, our libc++, `iresearch/utils/`, the code from DuckDB, the submodules. Use, extend or patch what is there.
- Two copies become one when you meet them, also when they only look alike. The best one takes over what the others did better and all their callers, and the others go in the same change. Copies that differ in a type or a flag become a template or a parameter.
- A new path replaces the old one and never runs beside it. It is never slower and never allocates or copies more.
- A dependency uses our copy of another library (our ICU inside our RE2) instead of bringing its own.

## Performance

A database runs its code per query, per batch, per row and per byte, billions of times. Efficiency is a requirement of every change, not a later pass: write the efficient version the first time.

### Everywhere

Cold code included, and whether a benchmark shows it or not. Each of these is small, all of them together are not, and large queries and wide tables hit what a benchmark misses.

- **Complexity:** the lowest one that slows nothing else down, O(1) over O(log n) and O(n) over O(n²), over columns, conditions, partitions and files as much as over rows.
- **No repeated work:** a lookup, size, conversion or check is done once and kept, outside the loop, and not again after the caller did it.
- **No avoidable allocation:** a value, a `std::vector` or a `std::string` over a `std::unique_ptr`; the stack, an arena or a reused buffer over the heap; `reserve` where the count is known, `irs::containers::ReserveMore` where a container grows in steps.
- **No avoidable copy:** pass views and references, move what is handed over, write straight into the destination (the output vector, the final buffer).
- **No fill of memory that is written next:** no `resize`, `assign(n, 0)`, `std::vector<T>(n)`, `T x{}` or `memset` before it, but `resize_and_overwrite`, `std::make_unique_for_overwrite` or `irs::ScratchVector`.
- **No unneeded indirection:** what is known at compile time is decided there, and there is no branch, virtual call, `std::function` or other type erasure where one concrete type or answer is enough.
- **Layout:** data read together lies together, hot fields first. A class carries no avoidable padding: its small members (flags, enums, 32-bit integers) are declared together, and first in a class whose base ends short of its alignment, where they fall into the base's tail padding. `-Wpadded` names the padding, `-Xclang -fdump-record-layouts-simple` the offsets. Reordering an existing class moves scalar members only: members with a constructor or a destructor keep their order, and constructor initializer lists and designated initializers follow the declarations.
- **A new `bool`, enum or 32-bit member goes beside the small members its class already has**, not beside the member it belongs to by meaning: look for them first. In a stored struct it goes to the end ([storage.md](storage.md)). `check-small-members` names a smaller order for a class that has one, but not where the order has another meaning: in a plain struct (no base, constructor or private member), whose values are given, compared and stored by position, and in a class with an atomic, a lock or an `ABSL_CACHELINE_ALIGNED` member. There a member that threads write while others read its neighbours is `ABSL_CACHELINE_ALIGNED`, since no order promises them different cache lines.

### Per batch and per row

Before writing, name what runs per query, per batch and per row or value. The last two are written for the machine, and allocate and copy nothing.

- Per row or value: no virtual call, `std::function`, `std::shared_ptr` copy or extra indirection (dispatch once per batch), no `memcpy` or `memset` of a few bytes with a runtime size, and no inline `throw` (one `[[noreturn]] IRS_NO_INLINE` function throws).
- Bounds and members are read into locals before the loop, since any store may alias them and force a reload.
- Branch-free code, or a loop specialized per batch, instead of a branch per row.
- An object created per row or value doesn't grow.
- In a state shared between threads a lock-guarded member stays behind its lock, and an atomic that is written often shares no cache line with members other threads read.

### Judging a change

- Refactors are free at runtime, an absent feature costs nothing, and test-only instrumentation exists only in debug builds.
- Engine behaviour never depends on measured durations or wall-clock freshness: use exact, structural signals.
- Where the efficient version costs something else (complexity, memory, an API, the format), show the trade-off and ask. Never pick the slower one silently.
- The bar is the fastest system, not only main. Before designing a hot path, read how the best ones do it in their newest code ("Who to compare with"), take the best of each and measure against them.
- A comparison does the same work on every side: the same answer, data, threads and settings, and the newest version of each. Every number names what it is compared with, and where we lose, the reason is measured too, never guessed.
- Microbenchmarks explain, end-to-end numbers decide: nothing gets slower than main on a meaningful case, and a benchmark is never tuned for at the expense of what it doesn't measure. The end-to-end numbers come from the `bench` suite against the merge base ([testing.md](testing.md), "Running").
- Measure with the `perf` preset (frame pointers, which `bench` lacks), on a quiet machine: the dev machines are shared with CI runners and other developers, so check `top -b -n 2 -d 1 -o %CPU` before each run, never measure while a build or test runs, and discard numbers that overlapped other load.

### Who to compare with

By theme, the most useful first.

| Theme | Systems |
|---|---|
| SQL execution | ClickHouse, Polars, DuckDB, Velox, StarRocks, Doris, DataFusion, Quickwit for GROUP BY and top-N, [quixote](https://github.com/kenn-io/quixote); only to run against: Umbra, CedarDB, [pgrust](https://github.com/malisper/pgrust) |
| SQL optimizer | Umbra, then CedarDB, which comes from it; DuckDB, StarRocks, [Axiom](https://github.com/facebookincubator/axiom), [Hyrise](https://github.com/hyrise/hyrise) (a test for almost every rule), Doris, DataFusion, ClickHouse |
| Object storage (S3): reading columns and indexes from it, caching them | Quickwit, ClickHouse, Umbra's paper on it ("Exploiting Cloud Object Storage for High-Performance Analytics"), Lance, infino, Vortex with spiraldb's [object-store-hedging](https://github.com/spiraldb/object-store-hedging), StarRocks, Doris, Pivot, DuckDB's caching extensions |
| Standard formats (CSV, JSON, Parquet, Arrow, ...) | Polars; for CSV [csveee](https://github.com/ackxolotl/csveee); for Parquet [Pivot](https://github.com/pivotlake/pivot) and [vortex-parquet](https://github.com/spiraldb/vortex-parquet); ClickHouse, DuckDB, arrow-rs with DataFusion, Arrow, Velox |
| Our own column format and its encodings | Vortex and the other projects of [spiraldb](https://github.com/spiraldb) (Scandal, FastLanes, OnPair, FSST, ALP, binned, PivCo), [pcodec](https://github.com/pcodec/pcodec), [CWIDA](https://github.com/cwida) (FastLanes, ALP, FSST, FSST+, C3), ClickHouse, DuckDB, [Nimble](https://github.com/facebookincubator/nimble), [BtrBlocks](https://github.com/maxi-k/btrblocks), Lance |
| Search: index format, queries, text analysis | [infino](https://github.com/infino-ai/infino), [luxir](https://github.com/luxir-search/luxir), tantivy and now and then [ParadeDB's fork](https://github.com/paradedb/tantivy) of it, Lucene (the first one for text analysis), Quickwit |
| Vector search | Qdrant, CWIDA (PDX, SuperKMeans, DuckIR), [unum-cloud](https://github.com/unum-cloud) (USearch, with [NumKong](https://github.com/ashvardanian/NumKong), formerly SimSIMD), infino |
| Kernels: strings, hashing, numeric and distance math, thread pools | [unum-cloud](https://github.com/unum-cloud) and its author's [own projects](https://github.com/ashvardanian) (StringZilla, NumKong, ForkUnion, less_slow.cpp) |
| Graph queries and algorithms | CWIDA's DuckPGQ, [LadybugDB](https://github.com/LadybugDB/ladybug) (formerly Kùzu), [GAP's reference kernels](https://github.com/sbeamer/gapbs) as the ceiling for algorithms, [LAGraph](https://github.com/GraphBLAS/LAGraph), [NetworKit](https://github.com/networkit/networkit), DuckDB's extensions onager, DuckGQL and petgraph; only to run against: Neo4j with GDS, Memgraph, ArangoDB |

- DuckDB means its extensions too: always check whether a core or a [community](https://github.com/duckdb/community-extensions) one does the job already, and how.
- Umbra and CedarDB publish no code, so read their plans and run them, and look first whether [Umbra's](https://umbra-db.com/#publications) or [HyPer's](https://hyper-db.de/index.html#publications) papers cover the problem. They inspired our external file cache and our formats engine, whose code is our own and quite different. csveee is the authors' code for one of these papers.
- Code comes only from projects under an MIT, BSD, Apache or PostgreSQL license. The others are run, and their docs and papers read, but their code is never opened: pgrust and ParadeDB's own extension (AGPL; its fork of tantivy is MIT), Neo4j and GDS (GPL), Memgraph and ArangoDB (BSL).

### What to measure with

[tests/bench/README.md](../../tests/bench/README.md) says which of these the `bench` suite runs. The others are run by hand.

| Theme | Benchmarks |
|---|---|
| SQL execution | one table: ClickBench, NYC taxi, ontime (flights), mgbench (machine logs), UK price paid; joins: TPC-H ([what each query stresses](https://www.vldb.org/pvldb/vol13/p1206-dreseler.pdf)), TPC-DS, SSB, Coffee Shop (a large star schema); growing data: [db-benchmark](https://github.com/duckdblabs/db-benchmark) (GROUP BY and joins) |
| SQL optimizer | [JOB](https://github.com/gregrahn/join-order-benchmark) (real, correlated data), TPC-DS, [SQLStorm](https://github.com/SQL-Storm/SQLStorm) (LLM-written queries), TPC-H |
| Object storage (S3) | [SearchBench](https://github.com/quickwit-oss/searchbench) and ClickBench with the data on S3, cold |
| Standard formats | ClickBench's data as CSV, JSON and Parquet, [JSONBench](https://github.com/ClickHouse/ClickBench/tree/main/json) |
| Our own column format and its encodings | ClickBench, SearchBench and [Public BI](https://github.com/cwida/public_bi_benchmark) (real user tables): file size, loading and cold reads |
| Search | SearchBench (logs, with aggregations and joins), search-benchmark-game (full-text queries) |
| Vector search | vectorbench |
| Kernels | [StringWars](https://github.com/ashvardanian/StringWars) for strings, and the benchmarks each library ships |
| Graph queries and algorithms | graphbench, LDBC SNB, Graphalytics, GAP |
| Small transactions | pgbench |
| One operator or kernel | microbenchmarks, when an end-to-end number needs explaining or a kernel needs tuning. [DuckDB's](https://github.com/duckdb/duckdb/tree/main/benchmark/micro) are a good source of cases, and [#3005](https://github.com/serenedb/serenedb/issues/3005) plans to bring them here |

## SIMD

- Plain code first: a loop that clang vectorizes, compiled for every instruction set that pays off. It is one piece of code to read and test, on amd64 and arm64 alike. Where it stays scalar, reshape it (`__restrict`, narrow types, one store per element, no exit in the middle) and check the generated code for both architectures.
- The vector types of `iresearch/utils/bits/simd.hpp` come second, where lanes depend on each other or the compiler misses the trick.
- Intrinsics come last: only where a measurement shows that the first two don't get there, and then in a helper of `simd.hpp` with a version for each architecture.
- The baseline ([cpp-third-party.md](cpp-third-party.md), "Building") has to be fast by itself. A kernel above it (AVX-512, SVE) is chosen at run time and stays only where it is measurably faster. Use the dispatch (`iresearch/utils/system/cpu_features.hpp`) and the vector types we have and add no others, so that one shared choice and libc++'s simd can replace them.
- arm64 runs the same NEON code on every Graviton, so judge it on all of them. [Checking arm without an arm machine](https://github.com/serenedb/serenedb/issues/3965) shows how to check and simulate it on an amd64 machine.
