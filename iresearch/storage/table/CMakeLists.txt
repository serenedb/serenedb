add_library_unity(duckdb_storage_table OBJECT row_group_reorderer.cpp
                  scan_state.cpp
)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:duckdb_storage_table>
    PARENT_SCOPE
)
