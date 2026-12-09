#include "iresearch/azure/azure_extension.hpp"
#include "iresearch/azure/azure_blob_filesystem.hpp"
#include "iresearch/azure/azure_dfs_filesystem.hpp"
#include "iresearch/azure/azure_secret.hpp"

namespace duckdb {

static void LoadInternal(ExtensionLoader &loader) {
	// Load filesystem
	auto &instance = loader.GetDatabaseInstance();
	auto &fs = instance.GetFileSystem();
	fs.RegisterSubSystem(make_uniq<AzureBlobStorageFileSystem>());
	fs.RegisterSubSystem(make_uniq<AzureDfsStorageFileSystem>());

	// Load Secret functions
	CreateAzureSecretFunctions::Register(loader);

	// Load extension config
	auto &config = DBConfig::GetConfig(instance);
	config.AddExtensionOption("azure_storage_connection_string",
	                          "Azure connection string, used for authenticating and configuring azure requests",
	                          LogicalType::VARCHAR);
	config.AddExtensionOption(
	    "azure_account_name",
	    "Azure account name, when set, the extension will attempt to automatically detect credentials",
	    LogicalType::VARCHAR);
	config.AddExtensionOption("azure_credential_chain",
	                          "Ordered list of Azure credential providers, in string format separated by ';'. E.g. "
	                          "'cli;workload_identity;managed_identity;env'",
	                          LogicalType::VARCHAR, nullptr);
	config.AddExtensionOption("azure_endpoint",
	                          "Override the azure endpoint for when the Azure credential providers are used.",
	                          LogicalType::VARCHAR, "blob.core.windows.net");
	config.AddExtensionOption("azure_http_stats",
	                          "Include http info from the Azure Storage in the explain analyze statement.",
	                          LogicalType::BOOLEAN, false);
	config.AddExtensionOption("azure_context_caching",
	                          "Enable/disable the caching of some context when performing queries. "
	                          "This cache is by default enable, and will for a given connection keep a local context "
	                          "when performing a query. "
	                          "If you suspect that the caching is causing some side effect you can try to disable it "
	                          "by setting this option to false.",
	                          LogicalType::BOOLEAN, true);

	AzureOptions default_options;
	config.AddExtensionOption("azure_read_buffer_size", "Size of the read buffer.", LogicalType::UBIGINT,
	                          Value::UBIGINT(default_options.read_buffer_size));

	config.AddExtensionOption("azure_write_block_size",
	                          "Size in bytes of each block for Blob/DFS writes. "
	                          "0 restores the default (8 MiB). Max 4000 MiB (Azure per-request limit). "
	                          "Azure hard-limits a blob to 50,000 blocks; increase this to write files "
	                          "larger than 50,000 × azure_write_block_size bytes.",
	                          LogicalType::UBIGINT, Value::UBIGINT(default_options.write_block_size));

	config.AddExtensionOption("azure_write_staged_blocks_per_commit",
	                          "Number of blocks staged before an intermediate CommitBlockList. "
	                          "0 (default) disables intermediate commits; the full block list is committed on close. "
	                          "Non-zero values make partial writes visible sooner at the cost of extra commit RPCs. "
	                          "Does not affect the 50,000-block blob limit; increase azure_write_block_size for that.",
	                          LogicalType::UBIGINT, Value::UBIGINT(default_options.write_staged_blocks_per_commit));

	config.AddExtensionOption("azure_write_blocks_in_flight",
	                          "Blocks of one blob write staged at the same time, on the async threads; 1 stages each "
	                          "block from the write that fills it.",
	                          LogicalType::UBIGINT, Value::UBIGINT(default_options.write_blocks_in_flight));

	auto *http_proxy = std::getenv("HTTP_PROXY");
	Value default_http_value = http_proxy ? Value(http_proxy) : Value(nullptr);
	config.AddExtensionOption("azure_http_proxy",
	                          "Proxy to use when login & performing request to azure. "
	                          "By default it will use the HTTP_PROXY environment variable if set.",
	                          LogicalType::VARCHAR, default_http_value);
	config.AddExtensionOption("azure_proxy_user_name", "Http proxy user name if needed.", LogicalType::VARCHAR,
	                          Value(nullptr));
	config.AddExtensionOption("azure_proxy_password", "Http proxy password if needed.", LogicalType::VARCHAR,
	                          Value(nullptr));
}

void AzureExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}
std::string AzureExtension::Name() {
	return "azure";
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(azure, loader) {
	duckdb::LoadInternal(loader);
}
}
