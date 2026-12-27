add_library(iceberg_common OBJECT iceberg_default.cpp iceberg_file_scan.cpp
                                  iceberg_file_writer.cpp iceberg_utils.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_common>
    PARENT_SCOPE)
