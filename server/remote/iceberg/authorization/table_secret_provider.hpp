#pragma once

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/types/value.hpp"
#include "server/catalog/secret/secret.hpp"

namespace duckdb {
class BuiltinFunctions;
class ClientContext;
class BaseSecret;
class IcebergCatalog;
struct SecretEntry;

//! Secret provider for Iceberg vended table credentials.
//!
//! Storage secrets created from vended credentials use this provider so httpfs'
//! refresh path can dispatch back into Iceberg. On refresh, the provider
//! reloads the table from the Iceberg REST catalog and replaces the expired
//! scoped storage secret with newly vended credentials.
class IcebergTableSecretProvider {
public:
	static const char *Provider();
	static bool SupportsStorageType(const std::string &storage_type);
	static void Register(BuiltinFunctions &loader);
	static void AddHTTPSecretsToOptions(SecretEntry &http_secret_entry, case_insensitive_map_t<Value> &options);
	static std::unique_ptr<SecretEntry> GetHTTPSecretForCatalog(ClientContext &context, IcebergCatalog &catalog);
	static Value MakeRefreshInfo(const std::string &catalog_name, const std::string &schema_name, const std::string &table_name);
	static std::unique_ptr<BaseSecret> CreateSecret(ClientContext &context, CreateSecretInput &input);
};

} // namespace duckdb
