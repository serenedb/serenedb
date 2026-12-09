#include "iresearch/iceberg/iceberg_extension.hpp"

#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/default/default_functions.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/main/extension_helper.hpp"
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

namespace duckdb {

static void SetDefaultFormatVersion(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull()) {
		throw InvalidConfigurationException("'%s' must be 2 or 3, got NULL", DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE);
	}
	auto version = parameter.GetValue<uint64_t>();
	if (version == 1) {
		throw NotImplementedException("Writing Iceberg tables with format-version 1 is not supported, use 2 or 3");
	}
	if (version < 2 || version > 3) {
		throw InvalidConfigurationException("'%s' must be 2 or 3, got %llu", DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE,
		                                    version);
	}
}

static void SetMetadataLogClockSkew(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull() || parameter.GetValue<int64_t>() < 0) {
		throw InvalidConfigurationException("'%s' must be a non-negative number of milliseconds",
		                                    METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE);
	}
}

static void SetUnsafeStructNullDefaultInterpretation(ClientContext &context, SetScope scope, Value &parameter) {
	auto &value = IcebergDefault::InterpretStructNullAsEmpty();
	if (parameter.IsNull()) {
		value = false;
		return;
	}
	auto interpretation = parameter.GetValue<string>();
	if (interpretation != "{}") {
		throw InvalidConfigurationException("'%s' must be NULL or '{}', got '%s'",
		                                    UNSAFE_STRUCT_NULL_DEFAULT_INTERP_CONFIG_VARIABLE, interpretation);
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

static void LoadRequiredExtension(DatabaseInstance &instance, const string &extension_name) {
	try {
		ExtensionHelper::AutoLoadExtension(instance, extension_name);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		throw MissingExtensionException("The iceberg extension requires the %s extension, but it could not be "
		                                "loaded. Try running \"INSTALL %s; LOAD %s;\" first.\nCause: %s",
		                                extension_name, extension_name, extension_name, error.RawMessage());
	}
	if (!instance.ExtensionIsLoaded(extension_name)) {
		throw MissingExtensionException("The iceberg extension requires the %s extension to be loaded!",
		                                extension_name);
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	auto &instance = loader.GetDatabaseInstance();
	LoadRequiredExtension(instance, "parquet");
	LoadRequiredExtension(instance, "avro");

	auto &config = DBConfig::GetConfig(instance);

	config.AddExtensionOption(VERSION_GUESSING_CONFIG_VARIABLE,
	                          "Enable globbing the filesystem (if possible) to find the latest version metadata. This "
	                          "could result in reading an uncommitted version.",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE,
	    "Skip structural Puffin verification for deletion-vector files. This unsafe compatibility option permits "
	    "reading invalid bare-blob files written by DuckDB Iceberg 1.5.3.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption("iceberg_test_force_token_expiry",
	                          "DEBUG SETTING: force OAuth2 token expiry for testing automatic refresh",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE,
	    "The Iceberg format version used when creating a new table without an explicit 'format-version' property. "
	    "Valid values are 2 and 3.",
	    LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_ICEBERG_FORMAT_VERSION), SetDefaultFormatVersion);
	config.AddExtensionOption(
	    "iceberg_use_metadata_log",
	    "Use metadata-log to select table metadata as of the transaction start for snapshot isolation. "
	    "Disable to accept the latest table metadata resolved by the transaction instead",
	    LogicalType::BOOLEAN, Value::BOOLEAN(true), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE,
	    "Clock-skew allowance in milliseconds when iceberg_use_metadata_log is enabled. Table metadata up to this "
	    "far after transaction start is considered visible. Set to 0 for strict timestamp comparisons.",
	    LogicalType::BIGINT, Value::BIGINT(DEFAULT_METADATA_LOG_CLOCK_SKEW_MS), SetMetadataLogClockSkew,
	    SetScope::GLOBAL);
	config.AddExtensionOption("iceberg_use_server_side_scan_planning",
	                          "Whether or not to use server-side scanning planning (if available)",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    "iceberg_logging_post_body_truncate_limit",
	    "Maximum number of characters of a REST catalog POST body to include in Iceberg log messages. "
	    "Bodies longer than this are truncated with a trailing '... (truncated)' marker. Set to 0 to omit the body.",
	    LogicalType::UBIGINT, Value::UBIGINT(10000));
	config.AddExtensionOption(
	    "iceberg_equality_delete_fast_filter",
	    "Apply byte-comparable equality deletes through a shared columnar flat hash filter instead of a bound "
	    "expression per delete row. Unsupported types retain the upstream expression path.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(true), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    UNSAFE_STRUCT_NULL_DEFAULT_INTERP_CONFIG_VARIABLE,
	    "DANGEROUS TESTING-ONLY SETTING: interpret a null Iceberg STRUCT default as an empty struct whose fields "
	    "use their own defaults. The only non-null value accepted is '{}'.",
	    LogicalType::VARCHAR, Value(LogicalType::VARCHAR), SetUnsafeStructNullDefaultInterpretation, SetScope::GLOBAL);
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
		loader.RegisterFunction(std::move(fun));
	}

	// Iceberg Scalar Functions
	for (auto &fun : IcebergFunctions::GetScalarFunctions()) {
		loader.RegisterFunction(fun);
	}

	// Iceberg COPY Function
	loader.RegisterFunction(IcebergCopyFunction::Create());

	SecretType secret_type;
	secret_type.name = "iceberg";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";

	loader.RegisterSecretType(secret_type);
	CreateSecretFunction secret_function = {"iceberg", "config", OAuth2Authorization::CreateCatalogSecretFunction};
	OAuth2Authorization::SetCatalogSecretParameters(secret_function);
	loader.RegisterFunction(secret_function);
	IcebergTableSecretProvider::Register(loader);

	CreateSecretFunction google_secret_function = {"iceberg", "google",
	                                               GoogleAuthorization::CreateCatalogSecretFunction};
	GoogleAuthorization::SetCatalogSecretParameters(google_secret_function);
	loader.RegisterFunction(google_secret_function);

	auto &log_manager = instance.GetLogManager();
	log_manager.RegisterLogType(make_uniq<IcebergLogType>());
	StorageExtension::Register(config, "iceberg", make_shared_ptr<IRCStorageExtension>());
	PlannerExtension::Register(config, IcebergPlanner::Create());
}

void IcebergExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}
string IcebergExtension::Name() {
	return "iceberg";
}

} // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(iceberg, loader) {
	LoadInternal(loader);
}
}
