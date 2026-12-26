add_library(
  iceberg_function_metadata OBJECT
  iceberg_answers.cpp iceberg_column_stats.cpp iceberg_metadata.cpp
  iceberg_partition_stats.cpp iceberg_properties.cpp iceberg_snapshots.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_function_metadata>
    PARENT_SCOPE)
