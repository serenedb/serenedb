add_subdirectory(scan)

add_library(iceberg_execution OBJECT iceberg_files_job.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:iceberg_execution>
    PARENT_SCOPE
)
