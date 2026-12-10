add_subdirectory(storage)

build_extension_library(
  clickhouse_scanner
  ${ALL_OBJECT_FILES}
  clickhouse_extension.cpp
  clickhouse_connection.cpp
  clickhouse_logging.cpp
  clickhouse_types.cpp
  clickhouse_filter_pushdown.cpp
  clickhouse_scanner.cpp
  clickhouse_query.cpp
  clickhouse_secrets.cpp)
target_link_libraries(clickhouse_scanner_extension PRIVATE clickhouse_cpp
                                                           database_connector)
