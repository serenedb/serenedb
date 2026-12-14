set(LINENOISE_FILES
    linenoise/highlighting.cpp
    linenoise/history.cpp
    linenoise/linenoise.cpp
    linenoise/linenoise-c.cpp
    linenoise/rendering.cpp
    linenoise/terminal.cpp)
set_property(SOURCE ${LINENOISE_FILES} APPEND PROPERTY COMPILE_OPTIONS ${SDB_NO_COVERAGE_FLAGS})

add_library(
  duckdb_shell STATIC
  shell_backslash_command.cpp
  shell_command_line_option.cpp
  shell_copy.cpp
  shell_extension.cpp
  shell.cpp
  shell_helpers.cpp
  shell_docs.cpp
  shell_manual.cpp
  shell_metadata_command.cpp
  shell_prompt.cpp
  shell_psql_renderer.cpp
  shell_renderer.cpp
  shell_highlight.cpp
  shell_profiler_renderer.cpp
  shell_progress_bar.cpp
  shell_render_table_metadata.cpp
  shell_windows.cpp
  ${LINENOISE_FILES})
target_compile_definitions(
  duckdb_shell PRIVATE HAVE_LINENOISE=1
                       SERENEDB_SHELL_VERSION="${SERENEDB_VERSION}")
target_link_libraries(duckdb_shell PUBLIC duckdb_static)
