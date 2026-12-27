add_library(iceberg_core_deletes OBJECT iceberg_delete_data.cpp
                                        iceberg_deletion_vector.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_core_deletes>
    PARENT_SCOPE)
