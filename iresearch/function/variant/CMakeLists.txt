add_library_unity(
  duckdb_function_variant
  OBJECT
  variant_column_shredding.cpp
  variant_extract.cpp
  variant_normalize.cpp
  variant_shredding.cpp
  variant_unshredding.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_function_variant>
    PARENT_SCOPE)
