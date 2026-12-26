add_library_unity(
  duckdb_table_func_system
  OBJECT
  columns.cpp
  databases.cpp
  instance.cpp
  logs.cpp
  profiling.cpp
  relations.cpp
  routines.cpp
  session.cpp
  storage.cpp
  test_all_types.cpp
  test_vector_types.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_table_func_system>
    PARENT_SCOPE)
