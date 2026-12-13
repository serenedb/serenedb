add_library_unity(duckdb_execution_index OBJECT index_type_set.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_execution_index>
    PARENT_SCOPE)
