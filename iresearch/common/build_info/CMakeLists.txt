add_library_unity(duckdb_build_info OBJECT build_info.cpp)
target_compile_definitions(duckdb_build_info
                           PRIVATE SERENEDB_VERSION="${SERENEDB_VERSION}")
add_dependencies(duckdb_build_info serene_build_commit)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_build_info>
    PARENT_SCOPE)
