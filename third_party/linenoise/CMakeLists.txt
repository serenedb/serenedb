include_directories(include/linenoise)

add_library(duckdb_linenoise OBJECT highlighting.cpp history.cpp linenoise.cpp
                                    linenoise-c.cpp rendering.cpp terminal.cpp)
target_compile_definitions(duckdb_linenoise PRIVATE HAVE_LINENOISE=1)
target_compile_options(duckdb_linenoise PRIVATE ${SDB_NO_COVERAGE_FLAGS})
set(SHELL_SOURCES
    ${SHELL_SOURCES} $<TARGET_OBJECTS:duckdb_linenoise>
    PARENT_SCOPE)
