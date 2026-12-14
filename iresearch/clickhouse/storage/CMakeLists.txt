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
  clickhouse_storage.cpp)
target_link_libraries(clickhouse_ext_storage PRIVATE clickhouse_cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:clickhouse_ext_storage>
    PARENT_SCOPE)
