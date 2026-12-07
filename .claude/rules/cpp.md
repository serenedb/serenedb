---
paths:
  - "server/**"
  - "iresearch/**"
  - "tests/**"
  - "examples/**"
  - "third_party/**"
---

# C++

Two kinds of code, with these rules in common: our own (`server/`, `iresearch/`, `tests/`, `examples/` and the in-tree parts of `third_party/`: [cpp-serenedb.md](cpp-serenedb.md), and [cpp-duckdb.md](cpp-duckdb.md) for the code from DuckDB in `iresearch/`) and the submodules ([cpp-third-party.md](cpp-third-party.md)).

- C++26 everywhere, forks included (the LLVM runtimes excepted): use the standard's facilities directly, never test the language version.
- Fix a problem where it is. Every submodule is ours to patch, so a dependency's bug or gap is fixed in the dependency, never worked around in its callers.
- Dependencies use each other (our libc++ inside DuckDB, DuckDB's ICU inside our RE2): reuse the copy we have instead of adding another.
- Our libc++ defaults `std::map`/`std::set` to `std::less<>`: their lookups (`find`, `contains`, `count`, `lower_bound`, `upper_bound`, `equal_range`) take the key you have, never a temporary; `operator[]`, `at`, `try_emplace` and `erase` still need a `key_type`.
- Formatting comes from each code's own tooling, never by hand: pre-commit for our code, a submodule's own `.clang-format` where it has one. pre-commit skips the code from DuckDB until a change of its own reformats it.
- Generated files change only through their generator. A generator whose outputs are committed has a check mode, listed in `scripts/check_generated.py`, which pre-commit runs: never a hook of its own.
- No forward declarations to avoid an include: include the header that defines the type.
- A hook, virtual function, field, setting or mode arrives with the code that uses it; a setting nothing reads anymore is deleted.
- A server file is checked where it is opened: every open asks `ClientContext::CheckFileAccess` for `pg_read_server_files` or `pg_write_server_files`. `check-server-file-checks` rejects testing membership in those roles by hand outside the places it lists, which name a file without opening it.
- Test code isn't refactored unasked: what it covers matters, its style much less.

## Performance

SereneDB is a database: its code runs per query, per batch, per row, per byte, billions of times. Efficiency is a requirement of every change, not a later pass: write the efficient version the first time.

- Before writing, name what runs per query, per batch and per row or value. Code that runs once per query or less is written for clarity; code per batch and per row is written for the machine.
- No allocation that can be avoided: reuse buffers across calls, reserve the exact size once, stack or arena over the heap, no temporary `std::string` or `std::vector` just to call something (take `std::string_view`, `std::span`, look up with the key you have).
- No copy that can be avoided: pass views and references, move what is handed over, write straight into the destination (the output vector, the final buffer) instead of a temporary that is copied.
- No zero fill of memory that is written later anyway: no `resize`, `assign(n, 0)`, `std::vector<T>(n)`, `T x{}` or `memset` before a fill; use `resize_and_overwrite`, `make_unique_for_overwrite` or an uninitialized buffer.
- No repeated work: a lookup, size, conversion or check is done once and kept, hoisted out of loops, and not repeated after the caller did it.
- In per-row and per-value loops: no virtual call, `std::function`, `shared_ptr` copy or extra indirection per value (dispatch once per batch); no libc call with a runtime size (`memcpy`/`memset` of a few bytes); no inline `throw` (throw from one `[[noreturn, gnu::cold, gnu::noinline]]` helper); bounds and members read into locals before the loop, since any store may alias them and force a reload; branchless or per-batch specialized code instead of a branch per row.
- Data read together lies together, hot fields first; an object created per row or per value doesn't grow.
- Before showing code, reread it against this list and fix what it finds.
- When the efficient variant costs something else (complexity, memory, an API or format change), present the trade-off; never silently pick the slower one.
- A class carries no avoidable padding: its small members (flags, enums, 32-bit integers) are declared together, and first in a class whose base ends short of its alignment, where they fall into the base's tail padding. `-Wpadded` names the padding, `-Xclang -fdump-record-layouts-simple` the offsets. Reordering an existing class moves scalar members only: members with a constructor or a destructor keep their order, and constructor initializer lists and designated initializers follow the declarations.
- In a state shared between threads a lock-guarded member stays behind its lock, and an atomic that is written often shares no cache line with members other threads read.
- Refactors are free at runtime, an absent feature costs nothing, and test-only instrumentation exists only in debug builds.
- Engine behaviour never depends on measured durations or wall-clock freshness: use exact, structural signals.
- Microbenchmarks explain, end-to-end numbers decide: nothing gets slower than main on a meaningful case, and a benchmark is never tuned for at the expense of what it doesn't measure. The end-to-end numbers come from the `bench` suite against the merge base ([testing.md](testing.md), "Running").
- Measure with the `perf` preset (frame pointers, which `bench` lacks), on a quiet machine: the dev machines are shared with CI runners and other developers, so check `top -b -n 2 -d 1 -o %CPU` before each run, never measure while a build or test runs, and discard numbers that overlapped other load.
