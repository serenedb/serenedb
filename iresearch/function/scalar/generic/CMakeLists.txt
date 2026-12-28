add_library_unity(
  duckdb_func_generic_main
  OBJECT
  barrier.cpp
  subquery_value.cpp
  constant_or_null.cpp
  error.cpp
  getvariable.cpp
  invoke.cpp
  nullif.cpp
)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:duckdb_func_generic_main>
    PARENT_SCOPE
)
