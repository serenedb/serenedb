add_library(iresearch STATIC)
target_include_directories(
    iresearch
    PUBLIC
        ${CMAKE_SOURCE_DIR}
        ${CMAKE_BINARY_DIR}
        ${CMAKE_SOURCE_DIR}/third_party/icu-cmake
        ${CMAKE_SOURCE_DIR}/third_party/postgres-cmake
)
target_include_directories(
    iresearch
    SYSTEM
    PUBLIC
        ${CMAKE_SOURCE_DIR}/third_party/concurrentqueue
        ${CMAKE_SOURCE_DIR}/third_party/magic_enum
        ${CMAKE_SOURCE_DIR}/third_party/tdigest
)
target_compile_definitions(iresearch PUBLIC MAGIC_ENUM_RANGE_MAX=255)
target_link_libraries(
    iresearch
    PUBLIC
        absl::crc32c
        absl::flags
        absl::flags_parse
        absl::flat_hash_map
        absl::flat_hash_set
        absl::node_hash_map
        absl::node_hash_set
        absl::random_random
        absl::status
        absl::statusor
        absl::strings
        absl::synchronization
        ada::ada
        boost_boost
        brotlidec
        brotlienc
        FastFloat::fast_float
        fmt::fmt
        lz4_static
        OpenSSL::Crypto
        OpenSSL::SSL
        re2::re2
        roaring::roaring
        simdjson
        simdutf
        snappy
        yaclib
        ZLIB::ZLIB
        zstd::zstd
    PRIVATE absl::failure_signal_handler absl::stacktrace absl::symbolize
)

include(Codegen)
sdb_iresearch_codegen()

add_subdirectory(analysis)
add_subdirectory(formats)
add_subdirectory(index)
add_subdirectory(io)
add_subdirectory(parallel)
add_subdirectory(runtime)
add_subdirectory(search)
add_subdirectory(types)
add_subdirectory(utils)
add_subdirectory(vector)

if(IRESEARCH_BENCH)
    target_compile_definitions(
        iresearch
        PUBLIC IRESEARCH_NO_GEO IRESEARCH_NO_VECTOR
    )
    return()
endif()

target_link_libraries(iresearch PUBLIC s2 sdb::blas PRIVATE stemmer-static)
