add_library(
  iceberg_catalog OBJECT
  iceberg_change.cpp
  iceberg_commit.cpp
  iceberg_keys.cpp
  iceberg_layout.cpp
  iceberg_manifests.cpp
  iceberg_names.cpp
  iceberg_rest.cpp
  iceberg_session.cpp
  iceberg_settings.cpp
  iceberg_source.cpp
  iceberg_statement.cpp
  iceberg_table.cpp
  iceberg_writer.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog>
    PARENT_SCOPE)
