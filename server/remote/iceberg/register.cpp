#include "server/database/engine.hpp"

#include "server/catalog/secret/manager.hpp"
#include "server/database/logging/log_manager.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/http_exception.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/scalar_function.hpp"
#include "iresearch/types/cast/default.hpp"
#include "server/function/built_in_functions.hpp"
#include "server/catalog/entry/macro.hpp"
#include "server/catalog/system/default_functions.hpp"
#include "server/catalog/storage_extension.hpp"
#include "server/database/engine.hpp"

#include "server/remote/iceberg/catalog/catalog.hpp"
#include "server/remote/iceberg/transaction/manager.hpp"
#include "server/remote/iceberg/function/functions.hpp"
#include "server/remote/iceberg/rest/catalog_api.hpp"
#include "server/remote/iceberg/authorization/google.hpp"
#include "server/remote/iceberg/authorization/oauth2.hpp"
#include "server/remote/iceberg/authorization/sigv4.hpp"
#include "server/remote/iceberg/authorization/table_secret_provider.hpp"
#include "server/remote/iceberg/utils.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/attach.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/default.hpp"
#include "server/remote/iceberg/function/copy_function.hpp"
#include "server/planner/pass.hpp"
#include "server/remote/iceberg/planning/planner.hpp"
#include "server/database/builtins.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

Value IcebergDefaultFormatVersionSetting::GetDefault() {
	return Value::UBIGINT(DEFAULT_ICEBERG_FORMAT_VERSION);
}

void IcebergDefaultFormatVersionSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	if (parameter.IsNull()) {
		throw InvalidConfigurationException("'%s' must be 2 or 3, got NULL", Name);
	}
	auto version = parameter.GetValue<uint64_t>();
	if (version == 1) {
		throw NotImplementedException("Writing Iceberg tables with format-version 1 is not supported, use 2 or 3");
	}
	if (version < 2 || version > 3) {
		throw InvalidConfigurationException("'%s' must be 2 or 3, got %llu", Name, version);
	}
}

Value IcebergMetadataLogClockSkewMsSetting::GetDefault() {
	return Value::BIGINT(DEFAULT_METADATA_LOG_CLOCK_SKEW_MS);
}

void IcebergMetadataLogClockSkewMsSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	if (parameter.IsNull() || parameter.GetValue<int64_t>() < 0) {
		throw InvalidConfigurationException("'%s' must be a non-negative number of milliseconds", Name);
	}
}

void IcebergUnsafeStructNullDefaultInterpSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	auto &value = IcebergDefault::InterpretStructNullAsEmpty();
	if (parameter.IsNull()) {
		value = false;
		return;
	}
	auto interpretation = parameter.GetValue<std::string>();
	if (interpretation != "{}") {
		throw InvalidConfigurationException("'%s' must be NULL or '{}', got '%s'", Name, interpretation);
	}
	value = true;
}

static std::unique_ptr<TransactionManager> CreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                               AttachedDatabase &db, Catalog &catalog) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	return std::make_unique<IcebergTransactionManager>(db, ic_catalog);
}

class IRCStorageExtension : public StorageExtension {
public:
	IRCStorageExtension() {
		attach = IcebergAttach::Attach;
		create_transaction_manager = CreateTransactionManager;
	}
};

StorageExtension &IcebergStorage() {
	static IRCStorageExtension storage;
	return storage;
}

void RegisterIceberg(BuiltinFunctions &loader) {
	auto &instance = loader.GetDatabaseInstance();

	// Iceberg Table Functions
	for (auto &fun : IcebergFunctions::GetTableFunctions(loader)) {
		loader.AddFunction(std::move(fun));
	}

	// Iceberg Scalar Functions
	for (auto &fun : IcebergFunctions::GetScalarFunctions()) {
		loader.AddFunction(fun);
	}

	// Iceberg COPY Function
	loader.AddFunction(IcebergCopyFunction::Create());

	SecretType secret_type;
	secret_type.name = "iceberg";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";

	loader.AddSecretType(secret_type);
	CreateSecretFunction secret_function = {"iceberg", "config", OAuth2Authorization::CreateCatalogSecretFunction};
	OAuth2Authorization::SetCatalogSecretParameters(secret_function);
	loader.AddFunction(secret_function);
	IcebergTableSecretProvider::Register(loader);

	CreateSecretFunction google_secret_function = {"iceberg", "google",
	                                               GoogleAuthorization::CreateCatalogSecretFunction};
	GoogleAuthorization::SetCatalogSecretParameters(google_secret_function);
	loader.AddFunction(google_secret_function);

	auto &log_manager = instance.GetLogManager();
	log_manager.RegisterLogType(std::make_unique<IcebergLogType>());
}

} // namespace duckdb
