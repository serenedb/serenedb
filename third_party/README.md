**Add every library to [licenses.json](licenses.json) and run `scripts/licenses.py`, which rewrites [LICENSES.md](LICENSES.md)!**

# Rules

**1. Fork upstream, keep patches on a version branch.** Fork into the serenedb
org and add it as a submodule. Our changes live on `vYYYY.MM.DD` branches on top
of an upstream commit, never on `main`, so what we changed stays visible and a
newer upstream can be rebased instead of hand-merged. The gitlink must be
reachable from such a branch and not older than the one on `main`;
`scripts/check_submodule_pointers.py` enforces it. `cmocka` and `yaclib` are the
exceptions -- they track their upstream remotes and carry no serenedb branches.

**2. Awkward upstream builds get a `<name>-cmake` directory.** When upstream's
build system is unusable for us, the submodule stays pristine and our CMakeLists
lives beside it. Nothing in the submodule is patched for build reasons, so an
update is a plain pointer bump.

**3. No submodule inside a submodule.** A recursive `git submodule update` must
produce the same tree as a non-recursive one, or the build depends on how the
checkout was made and CI stops matching a developer's tree. Remove any that a
fork introduces, on our version branch.

# Layout

32 submodules, all serenedb forks except `cmocka` and `yaclib`.

4 wrappers: `jemalloc-cmake`, `libstemmer_c-cmake`, `libxml2-cmake`,
`openssl-cmake`. Three of them carry generated per-arch config headers:
`jemalloc-cmake`, `libxml2-cmake`, `openssl-cmake`.

3 directories in-tree rather than submodules -- historical, to be fixed:
`fastText`, `llhttp`, `magic_enum`.

11 libraries in-tree as DuckDB and its extensions bundled them: `concurrentqueue`,
`fsst`, `jaro_winkler`, `parquet`, `pcg`, `pdqsort`, `shapelib`, `ska_sort`,
`tdigest`, `utf8proc`, `vergesort`.

3 directories in-tree as DuckDB itself keeps them, in its layout, include
spellings and formatting, so that DuckDB's newer changes diff cleanly: `dbgen`
(TPC-H, DuckDB's `extension/tpch/dbgen`), `dsdgen` (TPC-DS,
`extension/tpcds/dsdgen`) and `linenoise` (the shell's line editor,
`tools/shell/linenoise`).

Anything non-obvious about a specific library is commented where it happens in
`CMakeLists.txt` -- the OpenSSL pre-seeding and its drift guard, the header-only
ICU target that avoids a `re2 -> ICU::uc -> duckdb_static -> re2` cycle.

# Updating

Bump the submodule pointer onto a newer version branch. Three need more, and the
directories kept as DuckDB keeps them are ported change by change.

## dbgen, dsdgen and linenoise

Port DuckDB's newer changes to these directories, as the other upstream changes
are, through the upstream triage issues. The directories keep DuckDB's layout
and include spellings, so a change is compared file by file with DuckDB's
`extension/tpch/dbgen`, `extension/tpcds/dsdgen` and `tools/shell/linenoise`.
One difference: the headers DuckDB keeps directly in `dsdgen`'s and `linenoise`'s
`include/` sit in `include/dsdgen/` and `include/linenoise/`, as `dbgen`'s sit in
`include/dbgen/`, so our code includes them by the library's name and none of
their bare names reach its include paths. Their own files reach them by DuckDB's
spellings, through a private include path.
`linenoise` is formatted as DuckDB formats it, by clang-format 11.0.1 with DuckDB's
`.clang-format`, which it keeps; DuckDB leaves `dbgen` and `dsdgen` unformatted,
and so do we.

## OpenSSL

`openssl-cmake` carries what OpenSSL's build generates: the public headers and provider sources `Configure` makes, each platform's build information and the assembly. Run `scripts/update_openssl.py` after every bump of `third_party/openssl`: it regenerates all of them from the submodule's tree, the way the checked-in ones were made (`Configure <platform> no-zlib no-ktls`, no FIPS provider), and lists the sources `openssl-cmake/CMakeLists.txt` lacks or has beyond what OpenSSL itself builds there. Fix those lists until it reports nothing: only then does it record the commit it generated from, and pre-commit fails while that record and the submodule disagree. Engines and SRP stay out: `openssl-cmake` compiles them out for every consumer too.

ppc64le, s390x, riscv64 and loongarch64 build part of OpenSSL's assembly, so the script checks only the sources they share with the other platforms.

The generated `x86_64cpuid.s` and `s390xcpuid.S` lose their `.init` call of `OPENSSL_cpuid_setup`: musl runs `.init` before `.init_array`, where a sanitizer runtime initializes, so the instrumented call would crash every sanitizer build of a static musl binary at startup, and OpenSSL's initialization makes that call anyway. Low-level calls such as `SHA256_Init` never initialize OpenSSL, so until something else has, they run without the CPU's SHA and AVX instructions: hash through `iresearch/utils/crypto_hash.hpp`, whose classes initialize it.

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
