add_library(
    iresearch-test-writer
    OBJECT
    EXCLUDE_FROM_ALL
    iresearch/hook_file_system.cpp
    iresearch/index_dir.cpp
)
target_include_directories(
    iresearch-test-writer
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/iresearch
)
target_link_libraries(iresearch-test-writer PUBLIC iresearch)

if(SDB_GTEST OR SDB_BENCH_MICRO)
    add_library(iresearch-test-engine OBJECT iresearch/test_engine.cpp)
    target_include_directories(
        iresearch-test-engine
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/iresearch
    )
    target_link_libraries(iresearch-test-engine PUBLIC sereneserver iresearch)
endif()

if(SDB_GTEST)
    add_library(serenedb-gtest-command OBJECT gtest_command.cpp re2_command.cpp)
    target_include_directories(
        serenedb-gtest-command
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}
    )
    target_link_libraries(serenedb-gtest-command PUBLIC sereneserver gtest)
endif()

add_subdirectory(bench EXCLUDE_FROM_ALL)

if(SDB_GTEST)
    add_subdirectory(iresearch)
    add_subdirectory(server)
endif()

if(NOT TARGET serenedb)
    return()
endif()

set(objects
    search-benchmark-game-commands
    search-benchmark-game-tools
    search-benchmark-common
    iresearch-test-writer
)
if(SDB_GTEST OR SDB_BENCH_MICRO)
    list(APPEND objects iresearch-test-engine)
endif()
if(SDB_BENCH_MICRO)
    list(APPEND objects serenedb-bench-micro)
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
