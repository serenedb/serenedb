add_library(
    iresearch-merge-support
    STATIC
    EXCLUDE_FROM_ALL
    iresearch/index/merge/support/parallel_merge.cpp
)
target_link_libraries(iresearch-merge-support PUBLIC iresearch)

add_library(
    iresearch-test-writer
    OBJECT
    EXCLUDE_FROM_ALL
    iresearch/hook_file_system.cpp
    iresearch/index_dir.cpp
)
target_link_libraries(
    iresearch-test-writer
    PUBLIC iresearch iresearch-merge-support
)

add_subdirectory(bench EXCLUDE_FROM_ALL)

if(SDB_GTEST)
    add_library(serenedb-gtest OBJECT gtest_command.cpp)
    target_link_libraries(serenedb-gtest PUBLIC gtest absl::btree absl::strings)
    add_subdirectory(iresearch)
    add_subdirectory(server)
    add_library(
        serenedb-gtest-commands
        OBJECT
        croaring_command.cpp
        iresearch_command.cpp
        re2_command.cpp
    )
    target_link_libraries(
        serenedb-gtest-commands
        PUBLIC sereneserver iresearch-test-support
    )
endif()

if(NOT TARGET serenedb OR NOT (SDB_GTEST OR SDB_BENCH_MICRO))
    return()
endif()

set(objects search-benchmark-common iresearch-test-writer)
if(SDB_BENCH_MICRO)
    list(
        APPEND objects
        serenedb-bench-micro
        search-benchmark-game-tools
        search-benchmark-game-commands
    )
endif()
if(SDB_GTEST)
    list(
        APPEND objects
        serenedb-gtest
        serenedb-gtest-commands
        serenedb-tests
        serene_docs_corpus
        iresearch-test-support
        iresearch-tests
        iresearch-load-tests
        croaring-test-objects
        re2-test-objects
        iresearch-examples
    )
endif()
target_link_libraries(serenedb PRIVATE ${objects})
if(SDB_GTEST)
    add_dependencies(
        serenedb
        sdb-test-driver-v1
        sdb-test-driver-v2
        sdb-test-adbc-driver
    )
endif()
