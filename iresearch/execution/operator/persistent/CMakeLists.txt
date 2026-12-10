add_library_unity(
  duckdb_operator_persistent
  OBJECT
  copy_batch_slicer.cpp
  copy_output_lifecycle.cpp
  csv_rejects_table.cpp
  physical_batch_copy_to_file.cpp
  physical_copy_database.cpp
  physical_copy_to_file.cpp
  physical_export.cpp
  physical_merge_into.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_operator_persistent>
    PARENT_SCOPE)
