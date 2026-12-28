target_sources(
    sereneserver
    PRIVATE
        backslash_command.cpp
        command_line_option.cpp
        copy.cpp
        definitions.cpp
        docs.cpp
        dot_command.cpp
        functions.cpp
        helpers.cpp
        highlight.cpp
        manual.cpp
        profiler_renderer.cpp
        progress_bar.cpp
        prompt.cpp
        psql_renderer.cpp
        render_table_metadata.cpp
        renderer.cpp
        shell.cpp
        windows.cpp
)

add_subdirectory(
    ${CMAKE_SOURCE_DIR}/third_party/linenoise
    ${CMAKE_CURRENT_BINARY_DIR}/linenoise
)
target_sources(sereneserver PRIVATE ${SHELL_SOURCES})
target_include_directories(
    sereneserver
    PRIVATE ${CMAKE_SOURCE_DIR}/third_party/linenoise/include
)
