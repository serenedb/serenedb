#include "iresearch/duckdb.hpp"
#include "iresearch/azure/azure_blob_filesystem.hpp"
#include "iresearch/azure/azure_dfs_filesystem.hpp"
#include "iresearch/azure/azure_secret.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

Value AzureReadBufferSizeSetting::GetDefault() {
	return Value::UBIGINT(AzureOptions().read_buffer_size);
}

Value AzureWriteBlockSizeSetting::GetDefault() {
	return Value::UBIGINT(AzureOptions().write_block_size);
}

Value AzureWriteStagedBlocksPerCommitSetting::GetDefault() {
	return Value::UBIGINT(AzureOptions().write_staged_blocks_per_commit);
}

Value AzureWriteBlocksInFlightSetting::GetDefault() {
	return Value::UBIGINT(AzureOptions().write_blocks_in_flight);
}

Value AzureHttpProxySetting::GetDefault() {
	auto *http_proxy = std::getenv("HTTP_PROXY");
	return http_proxy ? Value(http_proxy) : Value(LogicalType::VARCHAR);
}

void RegisterAzure(BuiltinFunctions &loader) {
	// Load filesystem
	auto &instance = loader.GetDatabaseInstance();
	auto &fs = instance.GetFileSystem();
	fs.RegisterSubSystem(std::make_unique<AzureBlobStorageFileSystem>());
	fs.RegisterSubSystem(std::make_unique<AzureDfsStorageFileSystem>());

	// Load Secret functions
	CreateAzureSecretFunctions::Register(loader);
}

} // namespace duckdb
