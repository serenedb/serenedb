add_library(duckdb_skiplistlib STATIC SkipList.cpp)

target_include_directories(
  duckdb_skiplistlib
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>)
target_link_libraries(duckdb_skiplistlib PRIVATE duckdb_deps)

disable_target_warnings(duckdb_skiplistlib)
