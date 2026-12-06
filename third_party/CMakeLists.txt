# ------------------------------------------------------------------------------
# External Projects used by SereneDB
# ------------------------------------------------------------------------------

foreach(lang C CXX)
    string(
        APPEND CMAKE_${lang}_FLAGS
        " -Wall -Wextra -Wthread-safety -Wno-deprecated -Wno-missing-field-initializers -Wno-sign-compare -Wno-unused -Wno-unused-parameter"
    )
endforeach()

sdb_update_module(sqllogictest-rs stringzilla)

################################################################################
## JEMALLOC
################################################################################
if(SDB_ALLOC STREQUAL "JE")
    # jemalloc source is the third_party/jemalloc submodule; jemalloc-cmake
    # compiles it natively (no autotools) into the `jemalloc_native` target.
    sdb_add_module(jemalloc DIR jemalloc-cmake NO_WARNINGS)
    # Expose it as an IMPORTED target: it is linked globally, so it ends up in
    # the link interface of vendored libs that export() their targets (croaring),
    # and export() tolerates IMPORTED but not in-tree targets.
    add_library(jemalloc STATIC IMPORTED GLOBAL)
    set_target_properties(
        jemalloc
        PROPERTIES
            IMPORTED_LOCATION
                "${CMAKE_CURRENT_BINARY_DIR}/jemalloc-cmake/libjemalloc_native.a"
            INTERFACE_INCLUDE_DIRECTORIES
                "${CMAKE_CURRENT_SOURCE_DIR}/jemalloc-cmake/include"
    )
    add_dependencies(jemalloc jemalloc_native)
    link_libraries(jemalloc)
endif()

###############################################################################
## simdutf (SIMD UTF-8 validation + base64)
################################################################################

set(SIMDUTF_TESTS OFF CACHE BOOL "" FORCE)
set(SIMDUTF_TOOLS OFF CACHE BOOL "" FORCE)
set(SIMDUTF_ICONV OFF CACHE BOOL "" FORCE)
set(SIMDUTF_CXX_STANDARD ${CMAKE_CXX_STANDARD} CACHE STRING "" FORCE)
sdb_add_module(simdutf)
if(SDB_SANITIZE MATCHES "^Memory")
    target_compile_definitions(simdutf PUBLIC SIMDUTF_IMPLEMENTATION_ICELAKE=0)
endif()

################################################################################
## fast_float
################################################################################

set(FASTFLOAT_INSTALL OFF CACHE BOOL "" FORCE)
sdb_add_module(fast_float)

###############################################################################
## simdjson
################################################################################

set(SIMDJSON_ENABLE_THREADS OFF CACHE BOOL "" FORCE)
set(SIMDJSON_CXX_STANDARD ${CMAKE_CXX_STANDARD} CACHE STRING "" FORCE)
set(SIMDJSON_DEVELOPMENT_CHECKS ${SDB_DEV} CACHE BOOL "" FORCE)
sdb_add_module(simdjson)

################################################################################
## YACLib
################################################################################

set(YACLIB_FLAGS "CORO")
if(SDB_DEV)
    set(YACLIB_LOG "DEBUG")
else()
    set(YACLIB_LOG "")
endif()
sdb_add_module(yaclib)

################################################################################
## openssl
################################################################################

sdb_add_module(openssl DIR openssl-cmake)
set(OPENSSL_INCLUDE_DIR ${OPENSSL_INCLUDE_DIR} PARENT_SCOPE)
set(OPENSSL_LIBRARIES ${OPENSSL_LIBRARIES} PARENT_SCOPE)
set(OPENSSL_VERSION ${OPENSSL_VERSION} PARENT_SCOPE)

# Repeating the trick done by NuRaft that helped our build survive folly.
# Pre-seed the cache variables that cmake's FindOpenSSL.cmake consumes so any
# nested find_package(OpenSSL) (folly, curl, ...) short-circuits onto our vendored
# OpenSSL instead of silently linking against the system libssl/libcrypto and
# producing an ABI-mismatched binary. OPENSSL_INCLUDE_DIR was already set above
# by openssl-cmake's PARENT_SCOPE export; we only need to promote it to CACHE.
# OPENSSL_LIBRARIES is exported as the target names OpenSSL::{Crypto,SSL}, but
# FindOpenSSL's find_library() short-circuit needs file paths, so spell those
# out here.
set(OPENSSL_INCLUDE_DIR "${OPENSSL_INCLUDE_DIR}" CACHE PATH "" FORCE)
set(OPENSSL_CRYPTO_LIBRARY
    "${CMAKE_BINARY_DIR}/third_party/openssl-cmake/libcrypto.a"
    CACHE FILEPATH
    ""
    FORCE
)
set(OPENSSL_SSL_LIBRARY
    "${CMAKE_BINARY_DIR}/third_party/openssl-cmake/libssl.a"
    CACHE FILEPATH
    ""
    FORCE
)

# Snapshot the pre-seeded values so we can verify at the end of this file that
# no later add_subdirectory() has silently re-pointed OpenSSL at a system copy.
set(_sdb_expected_OPENSSL_INCLUDE_DIR "${OPENSSL_INCLUDE_DIR}")
set(_sdb_expected_OPENSSL_CRYPTO_LIBRARY "${OPENSSL_CRYPTO_LIBRARY}")
set(_sdb_expected_OPENSSL_SSL_LIBRARY "${OPENSSL_SSL_LIBRARY}")

################################################################################
## ZLIB-NG
################################################################################

set(WITH_GZFILEOP OFF CACHE BOOL "" FORCE)
set(ZLIB_COMPAT ON CACHE BOOL "" FORCE)
set(ZLIB_ENABLE_TESTS OFF CACHE BOOL "" FORCE)
set(ZLIBNG_ENABLE_TESTS OFF CACHE BOOL "" FORCE)
set(WITH_GTEST OFF CACHE BOOL "" FORCE)
set(WITH_OPTIM ON CACHE BOOL "" FORCE)
set(WITH_REDUCED_MEM OFF CACHE BOOL "" FORCE)
set(WITH_NEW_STRATEGIES ON CACHE BOOL "" FORCE)
set(WITH_NATIVE_INSTRUCTIONS OFF CACHE BOOL "" FORCE)
set(WITH_RUNTIME_CPU_DETECTION ON CACHE BOOL "" FORCE)
set(WITH_INFLATE_STRICT OFF CACHE BOOL "" FORCE)
set(WITH_INFLATE_ALLOW_INVALID_DIST OFF CACHE BOOL "" FORCE)
set(SKIP_INSTALL_ALL ON CACHE BOOL "" FORCE)
set(WITH_SANITIZER "OFF" CACHE STRING "" FORCE)

sdb_add_module(zlib-ng)

# For compatibility
add_library(ZLIB::ZLIB ALIAS zlib-ng)
set(ZLIB_FOUND ON CACHE BOOL "" FORCE)
set(ZLIB_INCLUDE_DIR "${CMAKE_CURRENT_BINARY_DIR}/zlib-ng" CACHE PATH "" FORCE)
set(ZLIB_LIBRARY zlib-ng CACHE STRING "" FORCE)

################################################################################
## BOOST
################################################################################

sdb_add_module(boost)
add_library(Boost::headers ALIAS boost_boost)

################################################################################
### property headers of the icu extension, which re2 reads
################################################################################

add_library(sdb_icu INTERFACE)
set_property(TARGET sdb_icu PROPERTY SYSTEM OFF)
target_include_directories(
    sdb_icu
    INTERFACE ${CMAKE_SOURCE_DIR}/iresearch/icu/properties
)

add_library(icu ALIAS sdb_icu)
add_library(ICU::uc ALIAS sdb_icu)

################################################################################
### abseil-cpp library
################################################################################

set(ABSL_PROPAGATE_CXX_STD OFF CACHE BOOL "" FORCE)
set(ABSL_USE_SYSTEM_INCLUDES ON CACHE BOOL "" FORCE)
sdb_add_module(abseil-cpp NO_WARNINGS)
target_link_libraries(absl_strings PUBLIC simdutf)

################################################################################
### geographiclib-c library -- geodesic computations, used by the spatial extension
################################################################################

sdb_update_module(geographiclib-c)
add_library(
    geographiclib
    STATIC
    "${CMAKE_CURRENT_SOURCE_DIR}/geographiclib-c/src/geodesic.c"
)
target_include_directories(
    geographiclib
    INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/geographiclib-c/src"
)

################################################################################
### re2 library
################################################################################

set(RE2_USE_ICU ON CACHE BOOL "" FORCE)
set(RE2_INSTALL OFF CACHE BOOL "" FORCE)
set(RE2_TEST ${SDB_GTEST} CACHE BOOL "" FORCE)
if(SDB_GTEST)
    file(WRITE ${CMAKE_FIND_PACKAGE_REDIRECTS_DIR}/gtest-config.cmake "")
    enable_testing()
endif()
sdb_add_module(re2 COVERAGE)
if(SDB_GTEST)
    get_target_property(re2_test_dir re2_tests SOURCE_DIR)
    get_target_property(re2_test_sources re2_tests SOURCES)
    list(TRANSFORM re2_test_sources PREPEND ${re2_test_dir}/)
    add_library(re2-test-objects OBJECT ${re2_test_sources})
    get_target_property(re2_test_features re2_tests COMPILE_FEATURES)
    target_compile_features(re2-test-objects PUBLIC ${re2_test_features})
    target_link_libraries(
        re2-test-objects
        PUBLIC re2 testing icu_extension gtest
    )
endif()

################################################################################
### tcmalloc library
################################################################################

if(SDB_ALLOC STREQUAL "TC")
    sdb_add_module(tcmalloc)
endif()

################################################################################
### googletest library
################################################################################

set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
set(GTEST_HAS_ABSL ON CACHE BOOL "" FORCE)
sdb_add_module(googletest NO_WARNINGS)

################################################################################
### benchmark library
################################################################################

set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
set(BENCHMARK_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
set(BENCHMARK_CXX_STANDARD ${CMAKE_CXX_STANDARD} CACHE STRING "" FORCE)
sdb_add_module(benchmark)

################################################################################
### fastText library
################################################################################

# TODO(mbkkt) make it submodule
add_subdirectory(fastText)

################################################################################
### BLAS
################################################################################
add_library(sdb_blas INTERFACE)
add_library(sdb::blas ALIAS sdb_blas)

set(USE_THREAD 0 CACHE BOOL "" FORCE)
set(USE_OPENMP 0 CACHE BOOL "" FORCE)
set(USE_LOCKING 1 CACHE BOOL "" FORCE)
set(NO_WARMUP 1 CACHE BOOL "" FORCE)
set(NO_AFFINITY 1 CACHE BOOL "" FORCE)
set(NO_LAPACK 0 CACHE BOOL "" FORCE)
set(C_LAPACK 1 CACHE BOOL "" FORCE)
set(BUILD_SINGLE 1 CACHE BOOL "" FORCE)
set(NO_CBLAS 1 CACHE BOOL "" FORCE)
set(CMAKE_Fortran_COMPILER NOTFOUND CACHE FILEPATH "" FORCE)
if(SDB_SANITIZE MATCHES "^Memory")
    message(
        STATUS
        "OpenBLAS: MSan build, building the generic C kernels instead of the assembly"
    )
    set(DYNAMIC_ARCH OFF CACHE BOOL "" FORCE)
    set(TARGET GENERIC CACHE STRING "" FORCE)
else()
    set(DYNAMIC_ARCH ON CACHE BOOL "" FORCE)
    if(ARCH_AARCH64)
        set(TARGET ARMV8 CACHE STRING "" FORCE)
        set(DYNAMIC_LIST
            "NEOVERSEN1;NEOVERSEV1;NEOVERSEN2;ARMV8SVE"
            CACHE STRING
            ""
            FORCE
        )
    elseif(ARCH_AMD64)
        set(TARGET HASWELL CACHE STRING "" FORCE)
        set(DYNAMIC_LIST
            "HASWELL;ZEN;SKYLAKEX;COOPERLAKE;SAPPHIRERAPIDS"
            CACHE STRING
            ""
            FORCE
        )
    endif()
endif()
set(NEED_PIC OFF CACHE BOOL "" FORCE)
sdb_add_module(OpenBLAS NO_WARNINGS)
target_link_libraries(sdb_blas INTERFACE openblas)
if(ARCH_AMD64 AND DYNAMIC_ARCH)
    foreach(_core SKYLAKEX COOPERLAKE SAPPHIRERAPIDS)
        target_compile_options(kernel_${_core} PRIVATE $<$<CONFIG:Debug>:-O2>)
    endforeach()
endif()

################################################################################
### pcg, header-only
################################################################################
add_library(pcg INTERFACE)
target_include_directories(pcg INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/pcg)

################################################################################
### faiss library
################################################################################
set(FAISS_OPT_LEVEL "dd")
set(FAISS_ENABLE_GPU ${SDB_IVF_BUILD_CUDA} CACHE BOOL "" FORCE)
set(FAISS_ENABLE_CUVS OFF CACHE BOOL "" FORCE)
set(FAISS_ENABLE_ROCM OFF CACHE BOOL "" FORCE)
set(FAISS_GPU_STATIC OFF CACHE BOOL "" FORCE)
set(FAISS_ENABLE_PYTHON OFF CACHE BOOL "" FORCE)
set(FAISS_ENABLE_EXTRAS OFF CACHE BOOL "" FORCE)
sdb_add_module(faiss)
set_property(TARGET faiss PROPERTY INTERFACE_COMPILE_OPTIONS "")
target_link_libraries(faiss PUBLIC pcg)
if(SDB_IVF_BUILD_CUDA)
    foreach(property LINK_LIBRARIES INTERFACE_LINK_LIBRARIES)
        get_target_property(libs faiss_gpu_objs ${property})
        list(
            TRANSFORM libs
            REPLACE "CUDA::cudart(>?)$" "CUDA::cudart_static\\1"
        )
        set_property(TARGET faiss_gpu_objs PROPERTY ${property} "${libs}")
    endforeach()
    target_include_directories(
        faiss_gpu_objs
        SYSTEM
        BEFORE
        PRIVATE
            "$<$<COMPILE_LANGUAGE:CUDA>:${SDB_CLANG_RESOURCE_DIR}/include/cuda_wrappers>"
    )
    target_include_directories(
        faiss_gpu_objs
        SYSTEM
        PRIVATE "${CUDAToolkit_LIBRARY_ROOT}/include/cccl"
    )
endif()

################################################################################
## snowball stemmer
################################################################################

sdb_add_module(libstemmer_c DIR libstemmer_c-cmake)

################################################################################
## LZ4
################################################################################

set(LZ4_BUILD_CLI OFF CACHE BOOL "" FORCE)
set(LZ4_POSITION_INDEPENDENT_LIB OFF CACHE BOOL "" FORCE)
set(LZ4_JCC_ERRATUM OFF CACHE BOOL "" FORCE)
sdb_add_module(lz4 DIR lz4/build/cmake)

################################################################################
## ZSTD
################################################################################

set(ZSTD_MULTITHREAD_SUPPORT OFF CACHE BOOL "" FORCE)
set(ZSTD_BUILD_PROGRAMS OFF CACHE BOOL "" FORCE)
set(ZSTD_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(ZSTD_BUILD_SHARED OFF CACHE BOOL "" FORCE)
set(ZSTD_INSTALL OFF CACHE BOOL "" FORCE)
sdb_add_module(zstd DIR zstd/build/cmake)
add_library(zstd::zstd ALIAS libzstd_static)

################################################################################
## SNAPPY
################################################################################

set(SNAPPY_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(SNAPPY_BUILD_BENCHMARKS OFF CACHE BOOL "" FORCE)
set(SNAPPY_INSTALL OFF CACHE BOOL "" FORCE)
sdb_add_module(snappy)

################################################################################
## BROTLI
################################################################################

set(BROTLI_BUILD_TOOLS OFF CACHE BOOL "" FORCE)
set(BROTLI_DISABLE_TESTS ON CACHE BOOL "" FORCE)
set(BROTLI_BUNDLED_MODE ON CACHE BOOL "" FORCE)
sdb_add_module(brotli)

################################################################################
## Google S2
################################################################################

set(BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(S2_USE_SYSTEM_INCLUDES ON CACHE BOOL "" FORCE)
sdb_add_module(s2geometry)

################################################################################
# llhttp
################################################################################

set(LLHTTP_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/llhttp/src/api.c
    ${CMAKE_CURRENT_SOURCE_DIR}/llhttp/src/http.c
    ${CMAKE_CURRENT_SOURCE_DIR}/llhttp/src/llhttp.c
)

add_library(llhttp STATIC ${LLHTTP_SOURCES})

target_include_directories(
    llhttp
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/llhttp/include"
)

################################################################################
## CURL (required by DuckDB's httpfs extension for S3 I/O)
################################################################################

# Force static HTTP(S)-only build, using our vendored OpenSSL.
set(BUILD_CURL_EXE OFF CACHE BOOL "" FORCE)
set(CURL_DISABLE_INSTALL ON CACHE BOOL "" FORCE)
set(CURL_ENABLE_EXPORT_TARGET OFF CACHE BOOL "" FORCE)
foreach(
    protocol
    DICT
    FILE
    FTP
    GOPHER
    IMAP
    IPFS
    LDAP
    LDAPS
    MQTT
    POP3
    RTSP
    SMTP
    TELNET
    TFTP
)
    set(CURL_DISABLE_${protocol} ON CACHE BOOL "" FORCE)
endforeach()
# nghttp2 was removed from third_party; force HTTP/2 off so curl does not pick
# up a system libnghttp2.
set(USE_NGHTTP2 OFF CACHE BOOL "" FORCE)
set(CURL_USE_OPENSSL ON CACHE BOOL "" FORCE)
set(CURL_USE_LIBPSL OFF CACHE BOOL "" FORCE)
set(CURL_ZSTD OFF CACHE STRING "" FORCE)
set(CURL_BROTLI OFF CACHE STRING "" FORCE)
set(CURL_USE_LIBSSH2 OFF CACHE BOOL "" FORCE)
set(CURL_USE_LIBSSH OFF CACHE BOOL "" FORCE)
set(USE_LIBIDN2 OFF CACHE BOOL "" FORCE)
set(ENABLE_UNIX_SOCKETS OFF CACHE BOOL "" FORCE)
set(PICKY_COMPILER OFF CACHE BOOL "" FORCE)
set(CURL_ENABLE_SSL ON CACHE BOOL "" FORCE)
# Pre-answer all of curl's check_symbol_exists() tests that link OpenSSL.
# Those tests pass OpenSSL::SSL / OpenSSL::Crypto via CMAKE_REQUIRED_LIBRARIES,
# but those are ALIAS targets from our vendored OpenSSL and don't propagate
# into a fresh try_compile subproject. We know the flavor and version of the
# OpenSSL we link, so pre-answer and skip the detection.
# Keep this list in sync with curl's CMakeLists.txt if curl is bumped.
set(HAVE_BORINGSSL 0 CACHE INTERNAL "")
set(HAVE_AWSLC 0 CACHE INTERNAL "")
set(HAVE_LIBRESSL 0 CACHE INTERNAL "")
set(HAVE_DES_ECB_ENCRYPT 1 CACHE INTERNAL "")
set(HAVE_SSL_SET0_WBIO 1 CACHE INTERNAL "")
set(HAVE_SSL_SET_QUIC_TLS_CBS 0 CACHE INTERNAL "")
set(HAVE_SSL_SET_QUIC_USE_LEGACY_CODEPOINT 0 CACHE INTERNAL "")
set(HAVE_SSL_SET1_ECH_CONFIG_LIST 0 CACHE INTERNAL "")

sdb_add_module(curl)

if(NOT TARGET CURL::libcurl)
    add_library(CURL::libcurl ALIAS libcurl_static)
endif()

################################################################################
## clickhouse-cpp (submodule; compiled into our own static lib; do NOT
## add_subdirectory its CMakeLists -- that bundles contrib/{absl,lz4,zstd}
## and collides with ours)
################################################################################

sdb_update_module(clickhouse-cpp)

file(
    GLOB_RECURSE CLICKHOUSE_CPP_SOURCES
    "${CMAKE_CURRENT_SOURCE_DIR}/clickhouse-cpp/clickhouse/*.cpp"
)
list(
    APPEND CLICKHOUSE_CPP_SOURCES
    "${CMAKE_CURRENT_SOURCE_DIR}/clickhouse-cpp/clickhouse/cityhash/city.cc"
)

add_library(clickhouse_cpp STATIC ${CLICKHOUSE_CPP_SOURCES})

target_include_directories(
    clickhouse_cpp
    SYSTEM
    PUBLIC
        "${CMAKE_CURRENT_SOURCE_DIR}/clickhouse-cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/clickhouse-cpp/clickhouse/cityhash"
)

target_compile_definitions(
    clickhouse_cpp
    PRIVATE WITH_OPENSSL=1
    PUBLIC
        CH_MAP_BOOL_TO_UINT8=0
        CH_USE_ABSEIL_FOR_BIGNUM=0
        CH_NON_OPTIONAL_CURRENT_ENDPOINT=1
)

target_link_libraries(
    clickhouse_cpp
    PUBLIC lz4_static zstd::zstd OpenSSL::SSL OpenSSL::Crypto
)

###############################################################################
## ada (WHATWG URL parsing) -- comes after simdutf (ADA_USE_SIMDUTF can use it)
################################################################################

set(ADA_TESTING OFF CACHE BOOL "" FORCE)
set(ADA_BENCHMARKS OFF CACHE BOOL "" FORCE)
set(ADA_TOOLS OFF CACHE BOOL "" FORCE)
set(ADA_USE_SIMDUTF ON CACHE BOOL "" FORCE)
sdb_add_module(ada)

###############################################################################
## croaring
################################################################################

if(SDB_GTEST AND EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/cmocka/CMakeLists.txt)
    set(ENABLE_ROARING_TESTS ON CACHE BOOL "" FORCE)
    set(ROARING_UNSAFE_FROZEN_TESTS ON CACHE BOOL "" FORCE)
    set(WITH_EXAMPLES OFF)
    sdb_add_module(cmocka EXCLUDE_FROM_ALL NO_WARNINGS)
    unset(WITH_EXAMPLES)
    get_directory_property(
        cmocka_version
        DIRECTORY cmocka
        DEFINITION cmocka_VERSION
    )
    include(CMakePackageConfigHelpers)
    file(WRITE ${CMAKE_FIND_PACKAGE_REDIRECTS_DIR}/cmocka-config.cmake "")
    write_basic_package_version_file(
        ${CMAKE_FIND_PACKAGE_REDIRECTS_DIR}/cmocka-config-version.cmake
        VERSION ${cmocka_version}
        COMPATIBILITY SameMajorVersion
    )
else()
    set(ENABLE_ROARING_TESTS OFF CACHE BOOL "" FORCE)
endif()
set(ROARING_USE_CPM OFF CACHE BOOL "" FORCE)
set(TEST_DATA_DIR tests/testdata/)
set(BENCHMARK_DATA_DIR benchmarks/realdata/)
sdb_add_module(croaring COVERAGE)
unset(TEST_DATA_DIR)
unset(BENCHMARK_DATA_DIR)
if(ENABLE_ROARING_TESTS)
    get_directory_property(
        croaring_targets
        DIRECTORY croaring/tests
        BUILDSYSTEM_TARGETS
    )
    set(croaring_tests)
    foreach(target IN LISTS croaring_targets)
        get_target_property(type ${target} TYPE)
        if(type STREQUAL "EXECUTABLE")
            list(APPEND croaring_tests ${target})
            target_compile_options(${target} PRIVATE -Wno-error)
        endif()
    endforeach()
    set_target_properties(
        ${croaring_tests}
        PROPERTIES
            C_STANDARD 23
            RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin/croaring-tests
    )
    add_custom_target(croaring-tests DEPENDS ${croaring_tests})
endif()

################################################################################
## fmt
################################################################################

sdb_add_module(fmt)

################################################################################
## libxml2
################################################################################

sdb_add_module(libxml2 DIR libxml2-cmake)

################################################################################
## Azure SDK (monolithic build)
################################################################################

sdb_add_module(azure-sdk-for-cpp DIR azure-cmake)

################################################################################
## cmark-gfm
################################################################################

set(CMARK_TESTS OFF CACHE BOOL "" FORCE)
set(CMARK_SHARED OFF CACHE BOOL "" FORCE)
set(CMARK_STATIC ON CACHE BOOL "" FORCE)
sdb_add_module(cmark-gfm)

target_include_directories(
    libcmark-gfm_static
    INTERFACE
        ${CMAKE_CURRENT_SOURCE_DIR}/cmark-gfm/src
        ${CMAKE_CURRENT_BINARY_DIR}/cmark-gfm/src
)
target_include_directories(
    libcmark-gfm-extensions_static
    INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/cmark-gfm/extensions
)

################################################################################
## libraries bundled with the DuckDB-derived code in iresearch/
################################################################################

add_subdirectory(fastpforlib)
add_subdirectory(fsst)
add_subdirectory(hyperloglog)
add_subdirectory(mbedtls)
add_subdirectory(shapelib)
add_subdirectory(skiplist)
add_subdirectory(utf8proc)
sdb_add_module(postgres DIR libpq-cmake NO_WARNINGS)

# !!! KEEP THIS LAST !!!
# Guard against a future add_subdirectory() in this file re-pointing OpenSSL at
# a system copy via find_package / CACHE FORCE / etc. The pre-seeded cache
# variables at the top of this file are what makes sure folly & curl link the
# vendored libssl/libcrypto; if any of them drift, the binary will silently go
# back to the ABI-mismatched state that crashes.
# if this starts breaking  - most likely someone in third_party is playing
# with FORCE setting variables. Then maybe dependency provider will help,
# but looks like overkill for now.
foreach(_var OPENSSL_INCLUDE_DIR OPENSSL_CRYPTO_LIBRARY OPENSSL_SSL_LIBRARY)
    if(NOT "${${_var}}" STREQUAL "${_sdb_expected_${_var}}")
        message(
            FATAL_ERROR
            "${_var} drifted from the vendored pre-seed.\n"
            "  expected: ${_sdb_expected_${_var}}\n"
            "  actual:   ${${_var}}\n"
            "Something added in third_party/ changed this cache variable. "
            "Re-point it at the vendored tree or rework the pre-seed at the "
            "top of third_party/CMakeLists.txt."
        )
    endif()
endforeach()
