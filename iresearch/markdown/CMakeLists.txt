set_extension_version_sources(markdown markdown_extension.cpp)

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
target_link_libraries(markdown_extension PRIVATE libcmark-gfm-extensions_static
                                               libcmark-gfm_static)
