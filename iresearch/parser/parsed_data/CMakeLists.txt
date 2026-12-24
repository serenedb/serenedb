add_library_unity(
  duckdb_parsed_data
  OBJECT
  alter_info.cpp
  attach_info.cpp
  copy_info.cpp
  create_function_info.cpp
  create_info.cpp
  drop_info.cpp
  object_name.cpp
  pragma_info.cpp
  sample_options.cpp
  transaction_info.cpp
  vacuum_info.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_parsed_data>
    PARENT_SCOPE)
