add_library(
    iresearch-test-index
    OBJECT
    EXCLUDE_FROM_ALL
    iresearch/hook_file_system.cpp
    iresearch/host.cpp
    iresearch/index/merge/support/parallel_merge.cpp
    iresearch/index_dir.cpp
    iresearch/store/simulated_object_store.cpp
)
target_include_directories(
    iresearch-test-index
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/iresearch
)
target_link_libraries(iresearch-test-index PUBLIC iresearch)

if(SDB_GTEST)
    add_library(
        serenedb-gtest-command
        OBJECT
        gtest_command.cpp
        iresearch_command.cpp
        re2_command.cpp
    )
    target_include_directories(
        serenedb-gtest-command
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}
    )
    target_link_libraries(
        serenedb-gtest-command
        PUBLIC iresearch-test-index iresearch gtest
    )
endif()

add_subdirectory(bench EXCLUDE_FROM_ALL)

if(SDB_GTEST)
    add_subdirectory(iresearch)
    add_subdirectory(server)
endif()

if(NOT TARGET serenedb OR NOT (SDB_GTEST OR SDB_BENCH_MICRO))
    return()
endif()

set(objects search-benchmark-common iresearch-test-index)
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
        serenedb-gtest-command
        serenedb-tests
        serene_docs_corpus
        iresearch-test-support
        iresearch-tests
        iresearch-load-tests
        re2-test-objects
        iresearch-examples
    )
endif()
target_link_libraries(serenedb PRIVATE ${objects})
