#include "iresearch/duckdb.hpp"
#include "iresearch/httpfs/http/httpfs_client.hpp"
#include "iresearch/httpfs/http/http_settings.hpp"
#include "iresearch/httpfs/create_secret_functions.hpp"
#include "iresearch/duckdb.hpp"
#include "iresearch/httpfs/s3/s3_settings.hpp"
#include "iresearch/httpfs/s3/s3fs.hpp"
#include "iresearch/httpfs/hffs.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/httpfs/crypto.hpp"
#include "iresearch/main/builtins.hpp"

namespace duckdb {

struct HTTPFSExtensionLoader {
	static void RegisterFileSystems(DatabaseInstance &instance) {
		auto &fs = instance.GetFileSystem();
		fs.RegisterSubSystem(std::make_unique<HTTPFileSystem>());
		fs.RegisterSubSystem(std::make_unique<HuggingFaceFileSystem>());
		fs.RegisterSubSystem(std::make_unique<S3FileSystem>(BufferManager::GetBufferManager(instance)));
	}

	static void RegisterSettings(DBConfig &config) {
		HTTPSettings::Initialize(config);
		S3Settings::Initialize(config);
	}

	static void RegisterSecrets(BuiltinFunctions &loader) {
		CreateS3SecretFunctions::Register(loader);
		CreateBearerTokenFunctions::Register(loader);
	}

	static void ConfigureEncryption(DBConfig &config) {
		config.encryption_util = std::make_shared<AESStateSSLFactory>();
	}

	static void Load(BuiltinFunctions &loader) {
		auto &instance = loader.GetDatabaseInstance();
		auto &config = DBConfig::GetConfig(instance);
		RegisterSettings(config);
		RegisterSecrets(loader);
		ConfigureEncryption(config);

		instance.GetLogManager().RegisterLogType(std::make_unique<HTTPFSInfoLogType>());
		RegisterFileSystems(instance);
	}
};

void RegisterHttpfs(BuiltinFunctions &loader) {
	HTTPFSExtensionLoader::Load(loader);
}

} // namespace duckdb
