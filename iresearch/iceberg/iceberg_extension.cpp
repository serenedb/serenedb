#include "iresearch/duckdb.hpp"

#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/default/default_functions.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/duckdb.hpp"

#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_manager.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/google.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/sigv4.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_table_secret_provider.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/iceberg/iceberg_attach.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/common/iceberg_default.hpp"
#include "iresearch/iceberg/function/copy/iceberg_copy_function.hpp"
#include "iresearch/planner/planner_extension.hpp"
#include "iresearch/iceberg/planning/iceberg_planner.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/settings.hpp"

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
	auto interpretation = parameter.GetValue<string>();
	if (interpretation != "{}") {
		throw InvalidConfigurationException("'%s' must be NULL or '{}', got '%s'", Name, interpretation);
	}
	value = true;
}

static unique_ptr<TransactionManager> CreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                               AttachedDatabase &db, Catalog &catalog) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	return make_uniq<IcebergTransactionManager>(db, ic_catalog);
}

class IRCStorageExtension : public StorageExtension {
public:
	IRCStorageExtension() {
		attach = IcebergAttach::Attach;
		create_transaction_manager = CreateTransactionManager;
	}
};

void RegisterIceberg(BuiltinFunctions &loader) {
	auto &instance = loader.GetDatabaseInstance();
	auto &config = DBConfig::GetConfig(instance);

#ifdef ICEBERG_ENABLE_EQUALITY_DELETE_WRITES
	config.AddExtensionOption(
	    ENABLE_EQUALITY_DELETES_CONFIG_VARIABLE,
	    "DANGEROUS TESTING-ONLY SETTING: when enabled, a DELETE on a v2 or v3 Iceberg table whose WHERE clause is a "
	    "pure "
	    "conjunction of equality predicates writes an Iceberg equality-delete file. Used to exercise the "
	    "equality-delete read path.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false));
#endif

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
	log_manager.RegisterLogType(make_uniq<IcebergLogType>());
	StorageExtension::Register(config, "iceberg", make_shared_ptr<IRCStorageExtension>());
	PlannerExtension::Register(config, IcebergPlanner::Create());
}

} // namespace duckdb
