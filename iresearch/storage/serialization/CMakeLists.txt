add_library_unity(duckdb_storage_serialization OBJECT
                  ${SDB_STORAGE_SERIALIZATION_SOURCES}
)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:duckdb_storage_serialization>
    PARENT_SCOPE
)
