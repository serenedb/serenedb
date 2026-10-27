---
title: Embedding IResearch
split: headings
---

# Embedding IResearch

IResearch is the search library of SereneDB for text, vector and geographic indexes. It can be built and installed on its own, without the server, and used from C++ applications and shared libraries.

## Build and install

Use Clang 23, CMake 3.30 or newer, Ninja, Python 3.9 or newer and Git. Initialize the submodules or leave `SDB_UPDATE_SUBMODULES` enabled. Set `CC` and `CXX` to your Clang 23 binaries if their names differ from the commands below.

```sh
CC=clang-23 CXX=clang++-23 cmake -S . -B build_library -G Ninja \
  -DIRESEARCH_LIBRARY=ON -DSDB_LTO=OFF -DSDB_DEBUG_INFO=NONE
cmake --build build_library --target iresearch-library --parallel 2
cmake --install build_library --prefix "$PWD/iresearch-install" --component IResearch
```

`IRESEARCH_LIBRARY` is `OFF` by default. It requires `SDB_STATIC=OFF` and cannot be combined with `IRESEARCH_BENCH`.

## Use from another project

```cmake
cmake_minimum_required(VERSION 3.30)
project(consumer LANGUAGES CXX)
find_package(IResearch CONFIG REQUIRED)
add_executable(consumer consumer.cpp)
target_link_libraries(consumer PRIVATE iresearch::iresearch)
```

Configure with `-DCMAKE_PREFIX_PATH=/absolute/path/to/iresearch-install`. `iresearch::iresearch` brings the headers, compiler options and all dependencies, so nothing else has to be found or built. The installation can be moved before configuring the consumer. The project in `examples/iresearch-library` is a complete consumer with text, vector and geographic queries.

Use the same Clang major version and target architecture as the library. The application and its C++ dependencies must use the C++ standard library of the package. C++ ABI and index format compatibility between versions is not guaranteed: install each version into a clean prefix.

The package includes third-party headers and libraries. Preserve their license files when redistributing it.

## Using the API

Initialize `irs::DuckDBEngine::Instance()` before creating tokenizers, writers or readers. Destroy all of them before calling `CloseDatabases()` and `Shutdown()`.

`irs::IndexWriter` writes an index under a directory of a DuckDB file system, such as a local directory. `FlushAndFsync()` on a batch returns the new segments. The application keeps the list of segments that form the index: add them with `irs::AppendSegmentList`, store the list, and open it with `irs::OpenSegmentList`.

SQL tokenizer expressions can use the functions of DuckDB core and `core_functions`. To change ICU settings such as `TimeZone`, run `SET GLOBAL` on a connection after `Initialize()`; passing them to `Initialize()` is not supported.
