add_subdirectory(
    ${CMAKE_SOURCE_DIR}/third_party/dbgen
    ${CMAKE_CURRENT_BINARY_DIR}/dbgen
)
include_directories(${CMAKE_SOURCE_DIR}/third_party/dbgen/include)

build_extension_library(tpch tpc_tables.cpp tpch_extension.cpp ${DBGEN_OBJECT_FILES})
