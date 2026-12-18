build_extension_library(
  adbc_scanner
  adbc_driver.cpp
  adbc_extension.cpp
  adbc_scan.cpp
  storage/adbc_catalog.cpp
  storage/adbc_insert.cpp
  storage/adbc_schema_entry.cpp
  storage/adbc_storage.cpp
  storage/adbc_table_entry.cpp
  storage/adbc_transaction.cpp
)
target_link_libraries(adbc_scanner_extension PRIVATE arrow_extension)
