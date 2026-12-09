add_library(duckdb_hyperloglog STATIC hyperloglog.cpp sds.cpp)

target_include_directories(
  duckdb_hyperloglog
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>)
target_link_libraries(duckdb_hyperloglog PRIVATE duckdb_deps)

disable_target_warnings(duckdb_hyperloglog)
