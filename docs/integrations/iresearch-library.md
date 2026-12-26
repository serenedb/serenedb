---
title: IResearch as a library
description: "Build IResearch as a full-text search library, install it, and use it from a C++ project with find_package."
sidebar_position: 6
split: page
---

# IResearch as a library

IResearch, the search engine inside SereneDB, can be built as a library for C++ projects that know nothing about SereneDB. The library covers full-text search: indexing documents, Lucene-style queries and BM25 ranking. Vector search, geo search and the server are not part of it.

## Requirements

- Linux with clang 23 and CMake 3.28 or later.
- A project that compiles as C++26 against the libc++ the library ships with. The install includes that libc++, and `find_package` passes the flags that make a consumer compile and link against it.

## Build and install

Configure SereneDB with `-DIRESEARCH_LIBRARY=ON`, build the `iresearch_library` target and install:

```bash
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DIRESEARCH_LIBRARY=ON -DSDB_STATIC=OFF -DSDB_LTO=OFF
cmake --build build --target iresearch_library
cmake --install build --prefix /opt/iresearch
```

The install holds one archive, `libiresearch_all.a`, with every dependency merged in, the headers a program needs to index and search, and a CMake package file.

## Use it from CMake

```cmake
cmake_minimum_required(VERSION 3.28)
project(app CXX)

find_package(iresearch REQUIRED)

add_executable(app main.cpp)
target_link_libraries(app PRIVATE iresearch::iresearch)
```

Configure the project with `-DCMAKE_PREFIX_PATH=/opt/iresearch -DCMAKE_CXX_COMPILER=clang++-23`. The linker drops the parts of the archive the program does not call.

## Public headers

A program includes these headers and nothing else from the install:

- `iresearch/analysis/text_tokenizer.hpp`
- `iresearch/common/memory_file_system.hpp`
- `iresearch/index/column_info.hpp`
- `iresearch/index/inverter/fields_inverter.hpp`
- `iresearch/index/segment_session.hpp`
- `iresearch/index/segment_view.hpp`
- `iresearch/parser/query_parser.hpp`
- `iresearch/search/detail/doc_collector.hpp`
- `iresearch/search/filters/boolean_filter.hpp`
- `iresearch/search/filters/filter_optimizer.hpp`
- `iresearch/search/scorers/bm25.hpp`
- `iresearch/store/storage.hpp`
- `iresearch/utils/duckdb_engine.hpp`

Every other installed header is there only because these include it and is internal: it can change between releases.

`examples/library` in the repository is a complete project of this kind: it indexes three documents in memory and prints the ranked hits of a query.
