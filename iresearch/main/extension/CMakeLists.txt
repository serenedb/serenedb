add_library(
  duckdb_main_extension OBJECT
  extension_alias.cpp
  extension_helper.cpp
  extension_install.cpp
  extension_load.cpp
  extension_loader.cpp
  extension_repository_manager.cpp
  external_extension_provider.cpp
  linked_extension_registry.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_main_extension>
    PARENT_SCOPE)
