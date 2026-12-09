cmake_minimum_required(VERSION 2.8.12...3.29)

project(MarkdownExtension)

set_extension_version_sources(markdown markdown_extension.cpp)

include_directories(include)

set(MARKDOWN_EXTENSION_FILES
    md_block_functions.cpp
    markdown_copy.cpp
    markdown_extension.cpp
    markdown_extraction_functions.cpp
    markdown_reader_files.cpp
    markdown_reader_functions.cpp
    markdown_scalar_functions.cpp
    markdown_types.cpp
    markdown_utils.cpp)

build_extension_library(markdown ${MARKDOWN_EXTENSION_FILES})
target_link_libraries(markdown_extension libcmark-gfm-extensions_static
                      libcmark-gfm_static)
target_include_directories(markdown_extension SYSTEM
                           INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

install(
  TARGETS markdown_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
