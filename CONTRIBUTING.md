# Contributing to SereneDB

Thanks for your interest in contributing! SereneDB is an early-stage project, and we appreciate every contribution.

## Getting Started

### Fork the repository

<p align="center">
  <img src="https://github.com/user-attachments/assets/82327bc5-331e-49af-8b5c-717f563b67d4" width="800" style="border-radius: 8px;">
</p>

### Clone the repository

```bash
git clone --filter=blob:none https://github.com/serenedb/serenedb.git
cd serenedb
git submodule update --init --depth 1 --jobs=$(nproc)
```

- `--filter=blob:none` brings the whole history without the contents of old versions, a fifth of the download. Git fetches those when a command needs them, such as `git blame` or `git log -p`; leave the option out to have everything offline.
- After a pull that moves a submodule, run the last command again. Without `--depth 1`, git downloads a submodule's whole history when it moved to a newer upstream.
- `scripts/shrink_checkout.py` gives an older checkout the submodules of a new one, which saves most where there are worktrees, since each has its own copy of every submodule. It prints what would go, and `--yes` does it: the history of the submodules, and the submodules that `.gitmodules` no longer has. A submodule with something that exists only on your machine, such as a commit you never pushed, a stash or a change that would go with it, stays as it is and is listed with the reason. The files of the submodules that stay are not touched, so nothing rebuilds, and neither is anything of the main repository. It also takes other checkouts: `scripts/shrink_checkout.py ~/serenedb ~/serenedb2`.
- The data that only tests read is in `tests/resources`, which the last command leaves out. `scripts/ci/test.py` checks out the directories of it that the tests it runs read; before running such a test by hand, run `git submodule update --init --checkout --depth 1 tests/resources`.

> **Using SSH?** Submodule URLs are HTTPS for easy cloning. If you prefer SSH, add this to your global git config:
> ```bash
> git config --global url."git@github.com:".insteadOf "https://github.com/"
> ```

### Build prerequisites

- Compiler: the official LLVM 23.1.8 release, the same binary as CI's. On Ubuntu, `sudo scripts/setup_dev_toolchain.sh --yes` installs it under `/opt`, points `clang`, `clang++`, `lld`, `clangd` and the other LLVM tools at it, with and without `-23`, takes `lldb` from apt.llvm.org, gives the machine one compiler cache for all its users ([below](#debug-info-and-disk-use)), and removes every other LLVM and every user's own ccache. Without `--yes` it prints what it would do.
- Build system: Ninja
- CMake >= 3.28
- Python 3 with PyYAML (`pip install pyyaml`, or Ubuntu's `python3-yaml`): the build generates code from specs with `scripts/codegen/`.
- Bison >= 3.8 and Flex: they generate the parser of the Lucene query syntax

The toolchain only moves forward.

### Build

```bash
cmake --preset lldb
cd build/
ninja
```

Additional build presets are defined in `CMakePresets.json`:
- `lldb` -- Debug build (`build/`), works with lldb, gdb, or any debugger
- `clangd` -- RelWithDebInfo build (`build_clangd/`), works well with the clangd language server in VSCode
- `asan`, `tsan`, `msan` -- RelWithDebInfo builds (`build_asan/`, `build_tsan/`, `build_msan/`) under AddressSanitizer, ThreadSanitizer and MemorySanitizer with origin tracking, on the system allocator, dynamically linked
- `bench` -- Release build (`build_bench/`), static linking, configured like the release packages: ThinLTO, no frame pointers and remapped machine code, so profile with the `perf` preset
- `perf` -- RelWithDebInfo build (`build_perf/`), static linking, `-O3` with frame pointers, for profiling

`lldb`, `clangd` and the sanitizer presets build with dev asserts, fault injection and the gtest suites (`SDB_GTEST`); `bench` and `perf` build none of them, so recovery tests and anything that sets `sdb_faults` can't run there.

The build type sets the defaults of the codegen options; each can be set on its own:

| | Debug | RelWithDebInfo | Release |
|---|---|---|---|
| Optimization | `-Og` | `-O3` | `-O3` |
| `SDB_FRAME_POINTERS` | on | on | off |
| `SDB_DEBUG_INFO` | `FULL` | `STACK` | `STACK` |
| `SDB_LTO` (ThinLTO) | off | off | on |
| `SDB_REMAP_EXECUTABLE` (serened's `--remap_executable` default) | off | off | on |
| `SDB_ORDER_FUNCTIONS` ([functions in the order of their use](#the-order-of-the-functions)) | off | off | on with `SDB_LTO` and `SDB_STATIC` on Linux |

`SDB_DEBUG_INFO` is `NONE`, `STACK` (line tables: symbolized stacks and perf, inlined frames included) or `FULL` (variables and types, tuned for lldb). Every preset builds with `FULL`, CI with `STACK`, and the release packages ship their `STACK` debug info separately, in a `-dbgsym` tarball and a `-dbg` package.

### Debug info and disk use

Every binary links most of the server statically, so debug info dominates its size. Two settings keep a build directory small:

- **Split DWARF** (`SDB_SPLIT_DWARF`, on by default except on macOS, off in CI): debug info is written once, into a `.dwo` file beside each object, and the binaries only point at those files. lldb, gdb, perf, `llvm-symbolizer` and `addr2line` follow the pointers on their own, as long as the build directory is there. A binary copied out of it keeps its symbols and line numbers but loses inlined frames, variables and types; to keep those too, pack the debug info next to the copy:

  ```bash
  llvm-dwp -e build/bin/serenedb -o /path/to/copy/serenedb.dwp
  ```

  lldb and gdb pick up `<binary>.dwp` beside the binary automatically.
- **Relative paths**: no build output holds an absolute path, except that the debug info of a build without ccache names libc++'s headers by theirs. `__FILE__` and coverage name sources relative to the repo root (`server/...`); debug info names the build directory relative to the repo root and sources relative to it, so lldb, perf and `llvm-symbolizer` find sources and `.dwo` files when run from the repo root (or point lldb at the checkout with `settings set target.source-map . <checkout>`). The build directory must not be the repo root itself.
- **ccache**: once it is installed, every build compiles through it and nothing needs setting: checkouts at any path, whatever name the compiler is given, share results. `-DSDB_CCACHE=OFF` compiles without it. One build of a preset takes about 2 GB of cache (measured: `clangd` 2.2 GB, `perf` 1.7 GB), so ccache's default `max_size` of 5 GB keeps about two builds: give a cache of your own about 10 GB per preset you build, `ccache --max-size=30G` for three, so switching branches still hits. `sudo scripts/setup_build_cache.sh` gives all users of a machine one cache, which also asks the caches of other machines, or S3, for what it lacks; without `--yes` it prints what it would do ([CI](.claude/rules/ci.md), "The compiler cache").
- **Thin archives**: static libraries (except on macOS) only reference their objects instead of holding copies, so they cannot be moved or installed without the build directory -- nothing in the build does that.

The build makes one binary, `serenedb`, and everything else is one of its commands, `serenedb <command> [args...]`; `serenedb --help` lists them. A link named after a command runs it, as `serened` runs `serenedb server`.

- With `SDB_GTEST` (the `lldb`, `clangd` and sanitizer presets), `serenedb test`, `serenedb iresearch-test`, `serenedb iresearch-load-test` and `serenedb re2-test` run the gtest suites of `tests/server/`, `tests/iresearch/`, its load test and the re2 fork; the target `iresearch-test` is a program of only the library and its tests, which needs nothing of the server to build. `serenedb iresearch-examples <example>` runs one of the iresearch examples. CRoaring's own test programs stay separate binaries under `bin/croaring-tests/`.
- With `SDB_BENCH_MICRO`, off by default (`cmake --preset perf -DSDB_BENCH_MICRO=ON`), `serenedb bench-micro <bench> [args...]` runs one micro benchmark (see [Performance](.claude/rules/cpp.md#performance)), and `search-benchmark-game-build` and `search-benchmark-game-query`, links to `serenedb`, are the search benchmark game's tools.
- The `bench` and `perf` presets link none of them: their `serenedb` holds no test or benchmark code, and its credits list only what it links.

`serenedb bench-micro` and the search benchmark game's tools copy their machine code into huge pages at startup (on Linux), so a benchmark doesn't measure where the linker placed the hot code. `IRS_PERF_MAP=1` writes the `/tmp/perf-<pid>.map` that `perf report` needs to name the copied code, and `IRS_REMAP_EXECUTABLE=0` keeps the code in place for `perf annotate`; both work for serened too. `IRS_SIMD_LEVEL=baseline` turns off the instruction set extensions iresearch picks at runtime (AVX-512; dotprod, i8mm and SVE on arm64), to measure the baseline code on a machine that has them. `IRS_SEEDING` sets how `search-benchmark-game-query` starts a top-k query: `on`, its default, first finds a score threshold to start from; `off` starts without one, as SQL always does; `write` also appends each TOP_k query's k-th score to `IRS_SEEDING_FILE`; `read` starts each query from the score recorded there.

### The search-benchmark-game build

`-DIRESEARCH_BENCH=ON` configures a tree for `search-benchmark-game` alone: its two tools are then standalone executables, linking an `iresearch` that leaves out vector search, geo, fastText, every tokenizer but `split_text`, every scorer but BM25, and match offsets, and nothing of `server/` is built. Such a tree compiles about a sixth of what the full one does, and it has no server, tests or micro benchmarks; `SDB_GTEST` and `SDB_BENCH_MICRO` are refused there.

```bash
cmake --preset perf -B build_sbg -DIRESEARCH_BENCH=ON
cmake --build build_sbg -t search-benchmark-game
```

### The embedded documentation index

`docs/` and a search index of it are built into `serenedb`, where the `sdb_docs` functions and the shell's `.docs` read them; a `docs/` change needs only a rebuild.

- To skip it, configure with `-DSDB_EMBEDDED_DOCS=OFF`; that build has no documentation to read.
- The build indexes the docs in memory with the freshly linked `serenedb`, `serenedb docs-index <corpus> <image>`, and `scripts/embed_docs_index.py` embeds the image into `serenedb`; no index files or data directory are written.
- On macOS the index gets a fixed 4 MiB region. When the build fails because the index outgrew it, raise `kCapacity` in `server/app/docs/index_image.cpp`.

### The order of the functions

A server starting from a cold disk should read only the code it uses, so the builds with `SDB_ORDER_FUNCTIONS` (the `bench` preset and the release packages) link `serenedb` twice. Between the links `scripts/order_functions.py` runs TPC-H, TPC-DS, searches in a text index, the messages of a driver, requests to the Elasticsearch API and to the MCP endpoint, the tests in its `COMMON_TESTS` and the examples of the docs on the first binary, their queries once more after a restart, and `scripts/trace_functions.py` notes with ptrace which functions they call. The second link places these functions next to each other: those of the start first, then the ones that at least 5% of the tests on one of the training's servers call (`SHARED` in `trace_functions.py`; a statement, an example of the docs and a test file each count as one), then the others in the order of their first use. A starting server reads the first two groups, the others stay on the disk until somebody calls them. Nothing of this is checked in, so nothing has to be kept up to date.

- **What you add is covered once something runs it:** a kind of statement as soon as an example of the docs has it, a search function as soon as it is in the script's `FILTERS`, an HTTP request as soon as it is in `REQUESTS`, a type or a codec as soon as `tests/sqllogic/generators/sdb/pg/simple/search_table_codec_types.py` lists it. A test of what many clients send belongs into `COMMON_TESTS`; every starting server reads the code that those call.
- **A kernel is found by its name:** the training calls only the kernels for its own CPU and for the bit widths in its data, and the others join them by name. So a kernel for a CPU is named like the one it replaces plus `Avx512`, `512`, `Ifma`, `Wide`, `Vnni`, `Sve`, `Dotprod` or `I8mm`, the one that every CPU can run may end in `Base`, `Scalar` or `Tree`, and a bit width is an unsigned template parameter.
- **The link tells how it went:** `a start reads 22 MB, statements share 32 of 165 MB of code`. More for a start means that a server reads more before it is ready, more for the statements that it reads more beside the first queries.
- **It costs** a minute or two of every link, more on a machine that is busy with other builds, about 2.5 GB of disk space beside the binary and 7 GB of memory (where less than 13 GB is free, fewer of its thirteen servers run at once). It needs a machine that can run the binary and trace a process of its own (ptrace, which Docker allows by default); cross builds leave it off. A server of the training that runs for more than ten minutes is stopped, and what it called until then counts.
- `-DSDB_ORDER_FUNCTIONS=OFF` links once. That binary behaves the same, but as a Release build it reads and moves all of its code at every start.
- Two links of the same tree place a few functions differently, so their binaries are not identical.

### The TPC data generators

The `tpch` and `tpcds` extensions, linked by default, carry the TPC-H and TPC-DS data generators, which the TPC licenses under its End User License Agreement rather than an open source license: a binary that includes them may be distributed only for free and with that agreement. `-DSDB_TPC_EXTENSIONS=OFF` leaves both out.

### Code from another repository

A repository that keeps this tree as a submodule builds its own code into `serenedb` rather than a second binary: `-DSDB_EXTERNAL_DIRS=<dir>;...` adds each directory, absolute or relative to this tree, after this tree's own, with the same compiler, flags and libraries, and a directory links its code into the binary with `target_link_libraries(serenedb PRIVATE <object library>)`. Its code registers itself like the built-in code.

### Registries

Code plugs into `serenedb` by registering itself in its own file, one line per entry: a command with `SDB_COMMAND kShell{"shell", &RunShell};`, a `--listen` scheme with `SDB_LISTEN_PROTOCOL`, and an HTTP API that `?api=` names with `SDB_HTTP_API`. A registration exists only when its object file is linked, so it goes into an object library or an executable's sources, never a static library: the engine's own listen protocols and HTTP APIs are in the `serene_listeners` object library. A name registered twice stops `serenedb` before `main`.

### Commands

`serenedb <command>` runs one of the registered commands, such as `server` in `server/app/server.cpp` and `shell` and `psql` in `server/app/shell_commands.cpp`; `serenedb` alone lists them. `serened`, a link to `serenedb` next to it, always runs `server`. A command that needs the server between steps of its own, such as filling the data directory before it starts or reading it after a clean stop, runs `app::Serve()` inside `app::RunWithEngine()` (`server/app/server.h`), as `server` does.

### Launch

```bash
./build/bin/serened ./build_data --listen='postgres://0.0.0.0:7890'
```

Connect via psql: `psql -h localhost -p 7890 -U postgres`

## Guides

Everything else has a page of its own under `.claude/rules/`. Claude Code loads a page when it opens a file the page covers, and "Branching, commits, PRs" in every session.

- [Branching, commits, PRs](.claude/rules/pull-requests.md), forks included.
- [C++](.claude/rules/cpp.md): what all our C++ shares, performance and SIMD included, and the pages for [our code](.claude/rules/cpp-serenedb.md) and [the submodules](.claude/rules/cpp-third-party.md).
- [Tests](.claude/rules/testing.md) and [writing sqllogic tests](.claude/rules/sqllogic.md).
- [CI](.claude/rules/ci.md).
- [Documentation](.claude/rules/docs.md).
- [Storage compatibility](.claude/rules/storage.md): changing anything SereneDB writes to disk.

---

# Thank you for your contribution <3

<p align="center">
  <img src="https://github.com/user-attachments/assets/86dedb73-478f-4344-9dcb-320200435b99" width="300" style="border-radius: 8px;">
</p>
