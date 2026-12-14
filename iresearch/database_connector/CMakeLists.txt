add_library(
  database_connector STATIC
  attached/attached_catalog.cpp
  attached/attached_table.cpp
  functions/configure_pool.cpp
  optimizer/aggregate_optimizer.cpp
  optimizer/optimizer_util.cpp
  optimizer/order_by_and_limit_optimizer.cpp
  query/query_writer.cpp
  table_scan/filter_pushdown.cpp
  table_scan/filter_util.cpp)
target_link_libraries(database_connector PUBLIC duckdb_static)
