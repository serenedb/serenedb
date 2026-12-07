add_library(
  clickhouse_ext_storage OBJECT
  clickhouse_catalog.cpp
  clickhouse_configure_pool.cpp
  clickhouse_connection_pool.cpp
  clickhouse_schema_entry.cpp
  clickhouse_table_entry.cpp
  clickhouse_insert.cpp
  clickhouse_delete.cpp
  clickhouse_update.cpp
  clickhouse_merge_into.cpp
  clickhouse_optimizer.cpp
  clickhouse_transaction.cpp
  clickhouse_transaction_manager.cpp
  clickhouse_storage.cpp
  ../../../database-connector/src/optimizer/order_by_and_limit_optimizer.cpp)

target_include_directories(
  clickhouse_ext_storage
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
          # dbconnector headers reached via clickhouse_scanner.hpp (BindData
          # base); object code comes from postgres_ext_dbconnector, same as in
          # ../CMakeLists, except the ORDER BY and LIMIT optimizer, which only
          # this extension uses.
          ${CMAKE_CURRENT_SOURCE_DIR}/../../../database-connector/src/include)
target_link_libraries(clickhouse_ext_storage PRIVATE clickhouse_cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:clickhouse_ext_storage>
    PARENT_SCOPE)
