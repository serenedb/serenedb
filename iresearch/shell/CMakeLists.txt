add_compile_definitions(HAVE_LINENOISE=1)
add_subdirectory(
    ${CMAKE_SOURCE_DIR}/third_party/linenoise
    ${CMAKE_CURRENT_BINARY_DIR}/linenoise
)

add_library(
    duckdb_shell
    STATIC
    shell.cpp
    shell_backslash_command.cpp
    shell_command_line_option.cpp
    shell_copy.cpp
    shell_definitions.cpp
    shell_docs.cpp
    shell_functions.cpp
    shell_helpers.cpp
    shell_highlight.cpp
    shell_manual.cpp
    shell_metadata_command.cpp
    shell_profiler_renderer.cpp
    shell_progress_bar.cpp
    shell_prompt.cpp
    shell_psql_renderer.cpp
    shell_render_table_metadata.cpp
    shell_renderer.cpp
    shell_windows.cpp
    ${SHELL_SOURCES}
)
target_compile_definitions(
    duckdb_shell
    PRIVATE SERENEDB_SHELL_VERSION="${SERENEDB_VERSION}"
)
target_include_directories(
    duckdb_shell
    PRIVATE ${CMAKE_SOURCE_DIR}/third_party/linenoise/include
)
target_link_libraries(duckdb_shell PUBLIC sereneserver)
