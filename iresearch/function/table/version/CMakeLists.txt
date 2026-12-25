add_library_unity(duckdb_func_table_version OBJECT pragma_version.cpp)
target_compile_definitions(duckdb_func_table_version
                           PRIVATE SERENEDB_VERSION="${SERENEDB_VERSION}")
add_dependencies(duckdb_func_table_version serene_build_commit)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_func_table_version>
    PARENT_SCOPE)
