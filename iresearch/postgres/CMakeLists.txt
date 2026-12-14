add_subdirectory(storage)

build_extension_library(
  postgres_scanner
  ${ALL_OBJECT_FILES}
  postgres_attach.cpp
  postgres_aws.cpp
  postgres_binary_copy.cpp
  postgres_binary_file_reader.cpp
  postgres_binary_parser.cpp
  postgres_binary_reader.cpp
  postgres_connection.cpp
  postgres_copy_from.cpp
  postgres_copy_to.cpp
  postgres_extension.cpp
  postgres_filter_pushdown.cpp
  postgres_hstore.cpp
  postgres_parameters.cpp
  postgres_query.cpp
  postgres_scanner.cpp
  postgres_secrets.cpp
  postgres_storage.cpp
  postgres_text_reader.cpp
  postgres_utils.cpp
  postgres_logging.cpp
  postgres_oauth.cpp)
target_link_libraries(postgres_scanner_extension
                      PRIVATE database_connector PostgreSQL::PostgreSQL)
