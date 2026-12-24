add_subdirectory(profiler)
add_subdirectory(secret)
add_subdirectory(settings)
add_subdirectory(buffered_data)

add_library(duckdb_main_builtins OBJECT builtins.cpp)
target_compile_definitions(
  duckdb_main_builtins
  PRIVATE $<$<BOOL:${SDB_TPC_EXTENSIONS}>:SDB_TPC_EXTENSIONS>)
set(ALL_OBJECT_FILES ${ALL_OBJECT_FILES}
                     $<TARGET_OBJECTS:duckdb_main_builtins>)

add_library_unity(
  duckdb_main
  OBJECT
  appender.cpp
  client_config.cpp
  client_context_file_opener.cpp
  client_context.cpp
  client_context_execution.cpp
  client_data.cpp
  client_verify.cpp
  config.cpp
  connection.cpp
  error_manager.cpp
  parse_iterator.cpp
  parser_context.cpp
  prepared_statement.cpp
  prepared_statement_data.cpp
  query_profiler.cpp
  query_result.cpp
  query_result_stream.cpp
  result_format.cpp
  result_unit.cpp
  retained_result_collection.cpp
  user_settings.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_main>
    PARENT_SCOPE)
