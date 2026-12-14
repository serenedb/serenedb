#include "iresearch/duckdb.hpp"
#include "iresearch/httpfs/http/httpfs_client.hpp"
#include "iresearch/httpfs/http/http_settings.hpp"
#include "iresearch/httpfs/create_secret_functions.hpp"
#include "iresearch/duckdb.hpp"
#include "iresearch/httpfs/s3/s3_settings.hpp"
#include "iresearch/httpfs/s3/s3fs.hpp"
#include "iresearch/httpfs/hffs.hpp"
#include "iresearch/logging/log_manager.hpp"
#ifdef OVERRIDE_ENCRYPTION_UTILS
#include "iresearch/httpfs/crypto.hpp"
#include "iresearch/main/builtin_extensions.hpp"
#elif defined(EMSCRIPTEN)
#include "mbedtls_wrapper.hpp"
#endif // OVERRIDE_ENCRYPTION_UTILS

namespace duckdb {

struct HTTPFSExtensionLoader {
	static void RegisterFileSystems(DatabaseInstance &instance) {
		auto &fs = instance.GetFileSystem();
		fs.RegisterSubSystem(std::make_unique<HTTPFileSystem>());
		fs.RegisterSubSystem(std::make_unique<HuggingFaceFileSystem>());
		fs.RegisterSubSystem(std::make_unique<S3FileSystem>(BufferManager::GetBufferManager(instance)));
	}

	static void RegisterSettings(DBConfig &config) {
		HTTPSettings::Register(config);
		S3Settings::Register(config);
		HTTPSettings::Initialize(config);
		S3Settings::Initialize(config);
	}

	static void RegisterSecrets(ExtensionLoader &loader) {
		CreateS3SecretFunctions::Register(loader);
		CreateBearerTokenFunctions::Register(loader);
	}

	static void ConfigureEncryption(DBConfig &config) {
#ifdef OVERRIDE_ENCRYPTION_UTILS
		config.encryption_util = std::make_shared<AESStateSSLFactory>();
#elif defined(EMSCRIPTEN)
		if (!config.encryption_util) {
			config.encryption_util = std::make_shared<duckdb_mbedtls::MbedTlsWrapper::AESStateMBEDTLSFactory>();
		}
#endif
	}

	static void Load(ExtensionLoader &loader) {
		auto &instance = loader.GetDatabaseInstance();
		auto &config = DBConfig::GetConfig(instance);
		RegisterSettings(config);
		RegisterSecrets(loader);
		ConfigureEncryption(config);

		instance.GetLogManager().RegisterLogType(std::make_unique<HTTPFSInfoLogType>());
		RegisterFileSystems(instance);
	}
};

void RegisterHttpfsExtension(ExtensionLoader &loader) {
	HTTPFSExtensionLoader::Load(loader);
}

} // namespace duckdb
