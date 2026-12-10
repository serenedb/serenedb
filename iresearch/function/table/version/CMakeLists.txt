add_library_unity(duckdb_func_table_version OBJECT pragma_version.cpp)
target_compile_definitions(
  duckdb_func_table_version
  PRIVATE DUCKDB_SOURCE_ID="${SDB_DUCKDB_SOURCE_ID}"
          DUCKDB_VERSION="${SDB_DUCKDB_VERSION}")

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_func_table_version>
    PARENT_SCOPE)
