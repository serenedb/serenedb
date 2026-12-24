build_extension_library(
  clickhouse_scanner
  clickhouse_connection.cpp
  clickhouse_dialect.cpp
  clickhouse_session.cpp
  clickhouse_source.cpp
  clickhouse_statement.cpp
  clickhouse_types.cpp
  clickhouse_writer.cpp
)
target_link_libraries(
    clickhouse_scanner_extension
    PRIVATE arrow_extension database_connector
)
