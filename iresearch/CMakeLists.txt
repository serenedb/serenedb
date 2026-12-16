find_package(FLEX)
find_package(BISON)
if(FLEX_FOUND AND BISON_FOUND)
    add_custom_command(
        OUTPUT ${CMAKE_CURRENT_SOURCE_DIR}/parser/lucene_lexer.cpp
        WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
        COMMAND
            ${CMAKE_SOURCE_DIR}/scripts/generate_c.sh ${FLEX_EXECUTABLE}
            iresearch/parser/lucene_lexer.cpp iresearch/parser/lucene_lexer.l
        MAIN_DEPENDENCY ${CMAKE_CURRENT_SOURCE_DIR}/parser/lucene_lexer.l
        VERBATIM
    )
    add_custom_command(
        OUTPUT ${CMAKE_CURRENT_SOURCE_DIR}/parser/lucene_parser.cpp
        WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
        COMMAND
            ${CMAKE_SOURCE_DIR}/scripts/generate_c.sh ${BISON_EXECUTABLE}
            iresearch/parser/lucene_parser.cpp iresearch/parser/lucene_parser.y
        MAIN_DEPENDENCY ${CMAKE_CURRENT_SOURCE_DIR}/parser/lucene_parser.y
        VERBATIM
    )
endif()

add_library(iresearch STATIC parser/lucene_lexer.cpp parser/lucene_parser.cpp)

add_library(duckdb_deps INTERFACE)
target_include_directories(
    duckdb_deps
    INTERFACE ${CMAKE_SOURCE_DIR} ${CMAKE_BINARY_DIR}
)
target_include_directories(
    duckdb_deps
    SYSTEM
    INTERFACE
        ${CMAKE_SOURCE_DIR}/third_party/concurrentqueue
        ${CMAKE_SOURCE_DIR}/third_party/fastpforlib
        ${CMAKE_SOURCE_DIR}/third_party/fsst
        ${CMAKE_SOURCE_DIR}/third_party/jaro_winkler
        ${CMAKE_SOURCE_DIR}/third_party/magic_enum
        ${CMAKE_SOURCE_DIR}/third_party/mbedtls/include
        ${CMAKE_SOURCE_DIR}/third_party/pcg
        ${CMAKE_SOURCE_DIR}/third_party/pdqsort
        ${CMAKE_SOURCE_DIR}/third_party/ska_sort
        ${CMAKE_SOURCE_DIR}/third_party/skiplist
        ${CMAKE_SOURCE_DIR}/third_party/tdigest
        ${CMAKE_SOURCE_DIR}/third_party/utf8proc/include
        ${CMAKE_SOURCE_DIR}/third_party/vergesort
)
target_compile_definitions(duckdb_deps INTERFACE MAGIC_ENUM_RANGE_MAX=255)
target_link_libraries(
    duckdb_deps
    INTERFACE
        absl::crc32c
        absl::node_hash_map
        absl::node_hash_set
        absl::strings
        absl::synchronization
        ada::ada
        brotlidec
        brotlienc
        FastFloat::fast_float
        fmt::fmt
        lz4_static
        re2::re2
        simdjson
        simdutf
        snappy
        ZLIB::ZLIB
        zstd::zstd
)
link_libraries(duckdb_deps)

include(Codegen)
sdb_add_codegen()
add_dependencies(duckdb_deps sdb_codegen)

add_subdirectory(analysis)
add_subdirectory(formats)
add_subdirectory(index)
add_subdirectory(search)
add_subdirectory(store)
add_subdirectory(utils)
add_subdirectory(network)
add_subdirectory(http)
add_subdirectory(pg)
add_subdirectory(cloud)
add_subdirectory(runtime)

target_include_directories(
    iresearch
    PUBLIC ${CMAKE_SOURCE_DIR} ${CMAKE_BINARY_DIR}
)
target_include_directories(
    iresearch
    SYSTEM
    PRIVATE
        ${CMAKE_SOURCE_DIR}/third_party/fastpforlib
        ${CMAKE_SOURCE_DIR}/third_party/utf8proc/include
        ${CMAKE_SOURCE_DIR}/third_party/zstd/lib/common
    PUBLIC ${CMAKE_SOURCE_DIR}/third_party/stringzilla/include
)

if(ARCH_AMD64)
    target_compile_definitions(
        iresearch
        PUBLIC SZ_USE_HASWELL=1 SZ_USE_SKYLAKE=1 SZ_USE_ICELAKE=1
    )
elseif(ARCH_AARCH64)
    target_compile_definitions(
        iresearch
        PUBLIC SZ_USE_NEON=1 SZ_USE_SVE=1 SZ_USE_SVE2=1
    )
endif()

target_link_libraries(
    iresearch
    PUBLIC
        icu
        absl::flat_hash_map
        absl::flat_hash_set
        absl::crc32c
        absl::flags
        absl::flags_parse
        absl::node_hash_map
        absl::node_hash_set
        absl::random_random
        absl::status
        absl::statusor
        absl::strings
        absl::synchronization
        fmt::fmt
        yaclib
        zlib
        zstd::zstd
        boost_boost
        simdjson
        simdutf
        pcg
        re2
        roaring::roaring
        duckdb_static
    PRIVATE
        absl::failure_signal_handler
        absl::stacktrace
        absl::symbolize
        duckdb_fsst
        lz4_static
        zxc::zxc_lib
)

add_subdirectory(optimizer)
add_subdirectory(planner)
add_subdirectory(parser)
add_subdirectory(function)
add_subdirectory(catalog)
add_subdirectory(common)
add_subdirectory(logging)
add_subdirectory(execution)
add_subdirectory(main)
add_subdirectory(parallel)
add_subdirectory(storage)
add_subdirectory(transaction)

add_library(
    duckdb_static
    STATIC
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:duckdb_fsst>
    $<TARGET_OBJECTS:duckdb_utf8proc>
    $<TARGET_OBJECTS:duckdb_fastpforlib>
    $<TARGET_OBJECTS:duckdb_skiplistlib>
    $<TARGET_OBJECTS:duckdb_mbedtls>
)
target_link_libraries(duckdb_static PUBLIC duckdb_deps)
unset(ALL_OBJECT_FILES)

add_subdirectory(icu)
target_link_libraries(duckdb_static PUBLIC icu_extension)

if(IRESEARCH_BENCH)
    add_library(
        json_serializer
        STATIC
        json/json_common.cpp
        json/json_serializer.cpp
        json/json_deserializer.cpp
    )
    target_link_libraries(json_serializer PUBLIC duckdb_static)
    target_link_libraries(iresearch PUBLIC json_serializer)
    target_compile_definitions(
        iresearch
        PUBLIC IRESEARCH_NO_GEO IRESEARCH_NO_VECTOR
    )
    return()
endif()

set(extensions core_functions parquet)
add_subdirectory(core_functions)
add_subdirectory(parquet)
if(SDB_TPC_EXTENSIONS)
    list(APPEND extensions tpch tpcds)
    add_subdirectory(tpch)
    add_subdirectory(tpcds)
endif()
list(
    APPEND extensions
    json
    httpfs
    avro
    iceberg
    postgres_scanner
    autocomplete
    icu
    inet
    spatial
    markdown
    clickhouse_scanner
    arrow
)
add_subdirectory(json)
add_subdirectory(httpfs)
add_subdirectory(avro)
add_subdirectory(iceberg)
add_subdirectory(database_connector)
add_subdirectory(postgres)
add_subdirectory(autocomplete)
add_subdirectory(inet)
add_subdirectory(spatial)
add_subdirectory(markdown)
add_subdirectory(clickhouse)
add_subdirectory(arrow)
add_subdirectory(shell)
list(TRANSFORM extensions APPEND _extension)
target_link_libraries(duckdb_static PUBLIC ${extensions})

target_link_libraries(
    iresearch
    PUBLIC OpenSSL::Crypto OpenSSL::SSL fasttext-static faiss s2
    PRIVATE stemmer-static llhttp
)
