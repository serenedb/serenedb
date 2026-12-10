build_extension_library(
  azure
  azure_blob_filesystem.cpp
  azure_dfs_filesystem.cpp
  azure_duckdb_transport.cpp
  azure_extension.cpp
  azure_filesystem.cpp
  azure_http_state.cpp
  azure_parsed_url.cpp
  azure_secret.cpp
  azure_storage_account_client.cpp
  http_state_policy.cpp)
target_link_libraries(azure_extension PRIVATE _azure_sdk)
