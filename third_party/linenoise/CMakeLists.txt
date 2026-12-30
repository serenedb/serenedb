include_directories(include/linenoise)

add_library(duckdb_linenoise OBJECT highlighting.cpp history.cpp linenoise.cpp
                                    linenoise-c.cpp rendering.cpp terminal.cpp)
target_link_libraries(duckdb_linenoise PRIVATE iresearch)
target_compile_options(duckdb_linenoise PRIVATE ${SDB_NO_COVERAGE_FLAGS})
set(SHELL_SOURCES
    ${SHELL_SOURCES} $<TARGET_OBJECTS:duckdb_linenoise>
    PARENT_SCOPE)
