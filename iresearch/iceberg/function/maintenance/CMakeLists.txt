add_library(iceberg_function_maintenance OBJECT iceberg_rewrite_data_files.cpp
                                                iceberg_rollback.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_function_maintenance>
    PARENT_SCOPE)
