add_library_unity(
  duckdb_statement
  OBJECT
  execute_statement.cpp
  explain_statement.cpp
  prepare_statement.cpp
  set_statement.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_statement>
    PARENT_SCOPE)
