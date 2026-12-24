build_extension_library(
  postgres_scanner
  postgres_connection.cpp
  postgres_dialect.cpp
  postgres_hstore.cpp
  postgres_reader.cpp
  postgres_session.cpp
  postgres_source.cpp
  postgres_statement.cpp
  postgres_transaction.cpp
  postgres_types.cpp
  postgres_writer.cpp)
target_link_libraries(postgres_scanner_extension PRIVATE database_connector)
