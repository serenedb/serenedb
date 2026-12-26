---
paths:
  - "third_party/**"
  - "cmake/**"
  - ".gitmodules"
---

# Submodules and dependencies

## What belongs in third_party

- **Worth a library:** something large and hard to get right that others define (compression, cryptography, Unicode, regular expressions, a file format, linear algebra), or a library at the top of its field that many use and test (abseil, libc++, CRoaring). Its upstream is alive.
- **Our own code instead:** an algorithm or data structure on our hot paths, a small or abandoned library, one we use a small part of, a second library for a job another one here already does.
- The libraries DuckDB bundled in-tree ([third_party/README.md](../../third_party/README.md) lists them) go one by one, replaced by our own code or by a library we already have.
- A new dependency is discussed with the maintainers first and added to `third_party/licenses.json` with its license files and the paths its code lives under; `scripts/licenses.py` rewrites `third_party/LICENSES.md` from it. Configure fails while serened is built from a third-party directory no entry covers, and `sdb_licenses` serves the entries a build links.
- Before calling a dependency unused, search the whole tree, the other submodules included; benchmarks don't count as users.

## Patching

Every submodule is our fork, so its bugs, gaps and slow paths are fixed in it ([cpp.md](cpp.md)). Branches, commits and updates: [pull-requests.md](pull-requests.md), "Forks".

- Look upstream first: its newer version, or a commit of its that has the fix, comes before a patch of ours.
- Every update rebases every patch: keep them few, small and apart, one concern each, and leave an unused part out of the build instead of editing it.
- Stay close to upstream: an update takes its newest commit and is measured before it lands.
- Patch in the submodule's own style: format the lines you change with its `.clang-format` when it has one (`git clang-format`), match the code around them otherwise, and never reformat lines you didn't change.
- Pattern matching goes through RE2: a fast path goes inside our RE2 fork, where every caller gets it.
- A generated submodule changes only through its script (`third_party/libstemmer_c`: `scripts/update_libstemmer.sh`; the libraries in `third_party/boost`: `scripts/update_boost.py`, after the first or the last `#include` of one).
- Submodules are shallow. To work in one: `git config remote.origin.fetch "+refs/heads/*:refs/remotes/origin/*" && git fetch origin --unshallow`.

## Building

- The root `CMakeLists.txt` owns compile policy. A dependency never sets the C++ standard, the build type, `-march`/`-mcpu`/`-mtune`/`-mno-*`, PIC, frame pointers, `-g`, `NDEBUG` or visibility for its tree: turn its option off, or delete the override in our copy. Exceptions: the LLVM runtimes and per-architecture dispatch kernels.
- One ISA baseline, Haswell on amd64 and `armv8-a+crc+crypto` on arm64, with the library's runtime dispatch above it where it has one (OpenBLAS `DYNAMIC_ARCH`, zlib-ng `WITH_RUNTIME_CPU_DETECTION`). After adding or updating a dependency, check `compile_commands.json`: every file carries the baseline and `-std=c++26`, and only dispatched kernels go above it.
- Configure a dependency in `third_party/CMakeLists.txt` with `set(<OPTION> <value> CACHE <type> "" FORCE)` before its `add_subdirectory`.
