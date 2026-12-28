add_subdirectory(
    ${CMAKE_SOURCE_DIR}/third_party/dsdgen
    ${CMAKE_CURRENT_BINARY_DIR}/dsdgen
)
include_directories(${CMAKE_SOURCE_DIR}/third_party/dsdgen/include)

build_extension_library(tpcds tpcds_extension.cpp ${DSDGEN_OBJECT_FILES})
