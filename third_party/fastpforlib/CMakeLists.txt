add_library(duckdb_fastpforlib STATIC bitpacking.cpp)

target_include_directories(
        duckdb_fastpforlib
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>)

disable_target_warnings(duckdb_fastpforlib)
