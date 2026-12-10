add_library(
    search-benchmark-common
    OBJECT
    executor.cpp
    index_builder.cpp
    line_source.cpp
)
target_link_libraries(search-benchmark-common PUBLIC iresearch simdjson)
target_compile_definitions(
    search-benchmark-common
    PUBLIC SDB_REMAP_EXECUTABLE=$<IF:$<BOOL:${SDB_REMAP_EXECUTABLE}>,true,false>
)
target_include_directories(
    search-benchmark-common
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_SOURCE_DIR}/tests/iresearch
)

add_library(search-benchmark-game-tools OBJECT build_index.cpp do_query.cpp)
target_link_libraries(
    search-benchmark-game-tools
    PUBLIC search-benchmark-common iresearch-test-writer
)

add_custom_target(search-benchmark-game)

if(IRESEARCH_BENCH)
    add_executable(search-benchmark-game-build build_index_main.cpp)
    add_executable(search-benchmark-game-query do_query_main.cpp)
    foreach(tool search-benchmark-game-build search-benchmark-game-query)
        target_link_libraries(
            ${tool}
            PRIVATE
                search-benchmark-game-tools
                search-benchmark-common
                iresearch-test-writer
        )
        add_dependencies(search-benchmark-game ${tool})
    endforeach()
    return()
endif()

add_library(search-benchmark-game-commands OBJECT commands.cpp)
target_link_libraries(
    search-benchmark-game-commands
    PUBLIC search-benchmark-game-tools sereneserver
)
add_dependencies(search-benchmark-game serenedb)
