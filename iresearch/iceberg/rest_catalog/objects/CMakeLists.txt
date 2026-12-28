add_library(rest_catalog_objects OBJECT ${SDB_ICEBERG_OBJECTS})

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:rest_catalog_objects>
    PARENT_SCOPE
)
