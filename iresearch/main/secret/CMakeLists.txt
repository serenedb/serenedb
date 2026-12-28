add_library_unity(duckdb_main_secret OBJECT secret.cpp default_secrets.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:duckdb_main_secret>
    PARENT_SCOPE
)
