add_library_unity(
  duckdb_statement
  OBJECT
  call_statement.cpp
  delete_statement.cpp
  execute_statement.cpp
  explain_statement.cpp
  insert_statement.cpp
  merge_into_statement.cpp
  prepare_statement.cpp
  select_statement.cpp
  set_statement.cpp
  update_statement.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_statement>
    PARENT_SCOPE)
