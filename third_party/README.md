**Add every library to [licenses.json](licenses.json) and run `scripts/licenses.py`, which rewrites [LICENSES.md](LICENSES.md)!**

# Rules

**1. Fork upstream, keep patches on a version branch.** Fork into the serenedb
org and add it as a submodule. Our changes live on `vYYYY.MM.DD` branches on top
of an upstream commit, never on `main`, so what we changed stays visible and a
newer upstream can be rebased instead of hand-merged. The gitlink must be
reachable from such a branch and not older than the one on `main`;
`scripts/check_submodule_pointers.py` enforces it. `postgres` and
`yaclib` are the exceptions -- they track their upstream remotes and carry no
serenedb branches.

A fork's current version branch is its default branch on GitHub: git starts every
submodule at the remote's default branch, whatever commit it needs, so any other
default is downloaded beside the commit we use, together with the history between
the two. `scripts/land.sh` moves the default to a version branch it creates.

Every submodule has two settings in `.gitmodules`. `shallow = true` clones it at
depth 1. `fetchRecurseSubmodules = false` leaves it to `git submodule update`:
otherwise `git pull` fetches the commit it moved to, with all the history before
it when that is a newer upstream.

**2. Awkward upstream builds get a `<name>-cmake` directory.** When upstream's
build system is unusable for us, the submodule stays pristine and our CMakeLists
lives beside it. Nothing in the submodule is patched for build reasons, so an
update is a plain pointer bump.

**3. No submodule inside a submodule.** A recursive `git submodule update` must
produce the same tree as a non-recursive one, or the build depends on how the
checkout was made and CI stops matching a developer's tree. Remove any that a
fork introduces, on our version branch.

**4. No heavy files that nothing here reads.** Every checkout pays for them. When a
fork has tens of MiB of test data, ports to other languages or code for other
CPUs, one commit of its version branch leaves them out, and its message has the
`git rm` commands that make it. Data that our tests read moves to
`tests/resources`, which only test runs check out.

# Layout

28 submodules, all serenedb forks except `postgres` and `yaclib`.

8 wrappers: `dbgen-cmake`, `icu-cmake`, `jemalloc-cmake`, `libstemmer_c-cmake`,
`libxml2-cmake`, `openssl-cmake`, `postgres-cmake`, `proj-cmake`.

2 directories in-tree rather than submodules -- historical, to be fixed:
`llhttp`, `magic_enum`.

3 libraries in-tree as DuckDB and its extensions bundled them: `concurrentqueue`,
`parquet`, `tdigest`.

3 directories in-tree as DuckDB itself keeps them, in its layout, include
spellings and formatting, so that DuckDB's newer changes diff cleanly: `dbgen`
(TPC-H, DuckDB's `extension/tpch/dbgen`), `dsdgen` (TPC-DS,
`extension/tpcds/dsdgen`) and `linenoise` (the shell's line editor,
`tools/shell/linenoise`).

Anything non-obvious about a specific library is commented where it happens in
`CMakeLists.txt` -- the OpenSSL pre-seeding and its drift guard, the header-only
ICU target that avoids a `re2 -> ICU::uc -> iresearch -> re2` cycle.

# Generated code

What the build can generate in a moment, from nothing but the checkout, it
generates into the build directory, and nobody commits it: `cmake/Codegen.cmake`.

The rest is committed, in a directory `<name>-cmake` of its own: what takes a
download (`icu-cmake`, `postgres-cmake`, `proj-cmake`), a dependency's own
configure on every platform (`jemalloc-cmake`, `openssl-cmake`) or long
(`dbgen-cmake`, 20 seconds).
[generated_from.txt](generated_from.txt) says what it was made from: for every
generator the upstream's commit, a hash of its scripts and one of its files. A
generator writes its entry when it has run (`scripts/generated_from.py`, which also
lists the generators and their files). pre-commit compares the entries with the
tree, and fails until the generator ran again when one of the three changed.

# Updating

Bump the submodule pointer onto a newer version branch. Six need more, and the
directories kept as DuckDB keeps them are ported change by change.

A commit that leaves files out is not rebased onto the newer upstream but made
again there, with the commands of its message: a rebase would stop at every file
upstream changed since.

## dbgen, dsdgen and linenoise

Port DuckDB's newer changes to these directories, as the other upstream changes
are, through the upstream triage issues. The directories keep DuckDB's layout
and include spellings, so a change is compared file by file with DuckDB's
`extension/tpch/dbgen`, `extension/tpcds/dsdgen` and `tools/shell/linenoise`.
One difference: the headers DuckDB keeps directly in `dsdgen`'s and `linenoise`'s
`include/` sit in `include/dsdgen/` and `include/linenoise/`, as `dbgen`'s sit in
`include/dbgen/`, so our code includes them by the library's name and none of
their bare names reach its include paths. Their own files reach them by DuckDB's
spellings, through a private include path. The answers to scale factors 10 and
100 are left out, since nothing reads them.
`linenoise` is formatted as DuckDB formats it, by clang-format 11.0.1 with DuckDB's
`.clang-format`, which it keeps; DuckDB leaves `dbgen` and `dsdgen` unformatted,
and so do we.

## boost

`third_party/boost` has the libraries that this repository's boost includes reach, each whole, so that another header of one of them needs no import. `scripts/update_boost.py` takes them from a boost release and commits in the submodule. Run it after the first `#include` of a library that isn't there, after the last one of a library went, and with a version to update boost (`scripts/update_boost.py 1.93.0`). `--from` takes them from a directory instead: an unpacked release, or a checkout of the boost monorepo after `./b2 headers`.

## PostgreSQL

Nothing builds from `third_party/postgres`: it is upstream PostgreSQL at a release tag, the source `scripts/generate_pg_catalog.py` generates the system catalogs from and `tests/pg_regress` takes PostgreSQL's regression suite from. A plain checkout leaves it out (`update = none`); `git submodule update --init --checkout third_party/postgres` fetches it. After moving the gitlink to a newer tag, run `scripts/generate_pg_catalog.py`, which regenerates the catalogs.

`postgres-cmake` holds what that script generates from PostgreSQL, `icu-cmake` what `scripts/icu/` generates from the Unicode Consortium's data, and `proj-cmake` what `scripts/generate_coordinate_systems.py` generates from PROJ's database, all three laid out at the paths the code including it spells (`server/catalog/system/generated/acl_defaults.gen.inc`), and the build puts them on the include path beside the repository root.

## OpenSSL

`openssl-cmake` carries what OpenSSL's build generates: the public headers and provider sources `Configure` makes, each platform's build information and the assembly. Run `scripts/update_openssl.py` after every bump of `third_party/openssl`: it regenerates all of them from the submodule's tree, the way the checked-in ones were made (`Configure <platform> no-zlib no-ktls`, no FIPS provider), and lists the sources `openssl-cmake/CMakeLists.txt` lacks or has beyond what OpenSSL itself builds there. Fix those lists until it reports nothing: only then does it record what it generated from, which pre-commit waits for. Engines and SRP stay out: `openssl-cmake` compiles them out for every consumer too.

ppc64le, s390x, riscv64 and loongarch64 build part of OpenSSL's assembly, so the script checks only the sources they share with the other platforms.

The generated `x86_64cpuid.s` and `s390xcpuid.S` lose their `.init` call of `OPENSSL_cpuid_setup`: musl runs `.init` before `.init_array`, where a sanitizer runtime initializes, so the instrumented call would crash every sanitizer build of a static musl binary at startup, and OpenSSL's initialization makes that call anyway. Low-level calls such as `SHA256_Init` never initialize OpenSSL, so until something else has, they run without the CPU's SHA and AVX instructions: hash through `iresearch/utils/hash/crypto.hpp`, whose classes initialize it.

## llvm-project

The version branch starts at an import commit instead of on LLVM's history, so that no fetch of it, with a depth or without, brings LLVM's 612 thousand commits. An update imports a newer LLVM commit and replays our commits on it:

```sh
cd third_party/llvm-project
git fetch --unshallow origin          # every commit after the import, if they are missing
ours=$(git rev-parse HEAD)
import=$(git rev-list --max-parents=0 HEAD)
git fetch --depth 1 https://github.com/llvm/llvm-project.git <commit>
git switch --orphan vYYYY.MM.DD-wip
git checkout <commit> -- .clang-format .clang-format-ignore .clang-tidy .git-blame-ignore-revs \
    .gitattributes .gitignore LICENSE.TXT cmake libc/LICENSE.TXT libc/hdr libc/include libc/shared \
    libc/src/__support libcxx libcxxabi libunwind llvm/CMakePresets.json llvm/cmake runtimes
git rm -rqf libcxx/docs libcxx/test libcxxabi/fuzz libcxxabi/test libcxxabi/www libunwind/docs libunwind/test
git commit                            # as the import before it, naming <commit>
git cherry-pick $import..$ours
```

## libstemmer_c

[Snowball](https://snowballstem.org/) stemming, carried as the generated C
distribution rather than the Snowball sources: the submodule holds the
unmodified output of `make dist_libstemmer_c`, so the build needs no Snowball
compiler, no `.sbl` sources and no Perl. Only the UTF-8 stemmers are compiled --
`make_stemmer_ptr` always passes a null charenc, which libstemmer reads as
UTF-8.

Run `scripts/update_libstemmer.sh`. It regenerates the distribution from
upstream, refreshes the source list in `libstemmer_c-cmake/CMakeLists.txt` and
commits in the submodule.

## jemalloc

Built with plain CMake instead of jemalloc's autotools `./configure`, against
config headers generated once per platform. We use jemalloc's default empty
prefix so it overrides libc `malloc`/`free` directly (serenedb links it globally
via `link_libraries(jemalloc)`), and therefore do not define
`JEMALLOC_NO_RENAME`. Linux only.

`jemalloc-cmake/include/` holds the arch-independent public headers, shared by
every arch because they all use the same empty prefix.
`include_linux_<arch>/jemalloc/internal/jemalloc_internal_defs.h.in` is the one
per-platform config header, kept as a template so the build can inject
`@JEMALLOC_CONFIG_MALLOC_CONF@`.

On a version bump, regenerate both. The common headers and `x86_64` are native;
other arches cross-generate with the Debian/Ubuntu `gcc-<arch>-linux-gnu`
toolchains.

```sh
cd third_party/jemalloc          # the submodule, at the target tag
./autogen.sh                     # produces ./configure (needs autoconf)

# x86_64 (native), and the source of the common include/ headers. Use clang:
# serenedb builds with clang and only clang's config is correct for the common
# headers -- gcc sets JEMALLOC_HAVE_ATTR_FORMAT_GNU_PRINTF, which clang rejects
# under -Wignored-attributes. The per-arch internal_defs are identical either
# way, so the cross arches below may use gcc.
./configure CC=clang CXX=clang++ --with-version=<ver>-0-g0
# harvest include/jemalloc/*.h + internal/jemalloc_preamble.h into
# jemalloc-cmake/include/, and internal/jemalloc_internal_defs.h into
# jemalloc-cmake/include_linux_x86_64/.../jemalloc_internal_defs.h.in

# other Linux arches, matching upstream LG_PAGE:
#   aarch64 : aarch64-linux-gnu     --with-lg-page=16 --with-lg-hugepage=29
#   ppc64le : powerpc64le-linux-gnu --with-lg-page=16 --with-lg-hugepage=21
#   riscv64 : riscv64-linux-gnu     --with-lg-page=16 --with-lg-hugepage=29
#   s390x   : s390x-linux-gnu       --with-lg-page=12 --with-lg-hugepage=20
make distclean
./configure --host=<triple> CC=<triple>-gcc --with-lg-page=<N> \
    --with-lg-hugepage=<M> --with-version=<ver>-0-g0
# harvest only jemalloc_internal_defs.h into the arch's dir as the .h.in
```

Then re-apply to every `jemalloc_internal_defs.h.in`:

1. `#define JEMALLOC_CONFIG_MALLOC_CONF ""` ->
   `#define JEMALLOC_CONFIG_MALLOC_CONF "@JEMALLOC_CONFIG_MALLOC_CONF@"`
   (required for the build)
2. Drop `JEMALLOC_HAVE_ATTR_FORMAT_GNU_PRINTF` -- non-standard, absent in 5.3.1.
3. Disable `JEMALLOC_HAVE_CLOCK_MONOTONIC_COARSE` -- it can go backwards after
   `clock_adjtime(ADJ_FREQUENCY)`; plain `CLOCK_MONOTONIC` is fine here.
