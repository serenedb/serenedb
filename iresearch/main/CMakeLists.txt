add_subdirectory(capi)
add_subdirectory(extension)
add_subdirectory(http)
add_subdirectory(profiler)
add_subdirectory(relation)
add_subdirectory(secret)
add_subdirectory(settings)
add_subdirectory(buffered_data)

add_library(duckdb_main_builtin_extensions OBJECT builtin_extensions.cpp)
target_compile_definitions(
  duckdb_main_builtin_extensions
  PRIVATE $<$<BOOL:${IRESEARCH_BENCH}>:IRESEARCH_BENCH>
          $<$<BOOL:${SDB_TPC_EXTENSIONS}>:SDB_TPC_EXTENSIONS>)
set(ALL_OBJECT_FILES ${ALL_OBJECT_FILES}
                     $<TARGET_OBJECTS:duckdb_main_builtin_extensions>)

add_library_unity(
  duckdb_main
  OBJECT
  appender.cpp
  attached_database.cpp
  client_config.cpp
  client_context_file_opener.cpp
  client_context.cpp
  client_context_execution.cpp
  client_context_wrapper.cpp
  client_data.cpp
  client_verify.cpp
  connection_manager.cpp
  config.cpp
  connection.cpp
  database.cpp
  parse_iterator.cpp
  parser_context.cpp
  statement_iterator.cpp
  database_path_and_type.cpp
  database_manager.cpp
  db_instance_cache.cpp
  error_manager.cpp
  external_resource_type_registry.cpp
  external_resources_manager.cpp
  extension_callback_manager.cpp
  prepared_statement.cpp
  prepared_statement_data.cpp
  relation.cpp
  query_profiler.cpp
  query_result.cpp
  query_result_stream.cpp
  result_format.cpp
  result_set_manager.cpp
  result_unit.cpp
  retained_result_collection.cpp
  user_settings.cpp
  valid_checker.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_main>
    PARENT_SCOPE)
