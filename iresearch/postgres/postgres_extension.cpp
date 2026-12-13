#include "iresearch/duckdb.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/postgres/postgres_storage.hpp"
#include "iresearch/postgres/postgres_binary_copy.hpp"
#include "iresearch/postgres/postgres_secrets.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_connection_pool.hpp"
#include "iresearch/postgres/storage/postgres_optimizer.hpp"
#include "iresearch/planner/extension_callback.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_state.hpp"
#include "iresearch/main/connection_manager.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/postgres/postgres_logging.hpp"
#include "iresearch/postgres/postgres_hstore.hpp"
#include "iresearch/postgres/postgres_oauth.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/settings.hpp"

using namespace duckdb;

class PostgresExtensionState : public ClientContextState {
public:
	bool CanRequestRebind() override {
		return true;
	}
	RebindQueryInfo OnPlanningError(ClientContext &context, SQLStatement &statement, ErrorData &error) override {
		if (error.Type() != ExceptionType::BINDER) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		auto &extra_info = error.ExtraInfo();
		auto entry = extra_info.find("error_subtype");
		if (entry == extra_info.end()) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		if (entry->second != "COLUMN_NOT_FOUND") {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		// clear caches and rebind
		PostgresClearCacheFunction::ClearPostgresCaches(context);
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}
};

class PostgresExtensionCallback : public ExtensionCallback {
public:
	void OnConnectionOpened(ClientContext &context) override {
		context.registered_state->Insert("postgres_extension", make_shared_ptr<PostgresExtensionState>());
	}
};

void PgNullByteReplacementSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	if (parameter.IsNull()) {
		return;
	}
	for (const auto c : StringValue::Get(parameter)) {
		if (c == '\0') {
			throw BinderException("NULL byte replacement string cannot contain NULL values");
		}
	}
}

void PgStalenessQuerySetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	if (!parameter.IsNull()) {
		const auto &query = StringValue::Get(parameter);
		if (!query.empty() && query.find("${SCHEMA}") == string::npos) {
			throw InvalidInputException("pg_staleness_query must contain a ${SCHEMA} placeholder");
		}
	}
	PostgresClearCacheFunction::ClearCacheOnSetting(info);
}

void PgArrayAsVarcharSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	PostgresClearCacheFunction::ClearCacheOnSetting(info);
}

void PgNumericAsVarcharSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	PostgresClearCacheFunction::ClearCacheOnSetting(info);
}

void PgNumericNanAsNullSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	PostgresClearCacheFunction::ClearCacheOnSetting(info);
}

void PgUseInformationSchemaIntrospectionSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	PostgresClearCacheFunction::ClearCacheOnSetting(info);
}

void PgStalenessQueryEnabledSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	PostgresClearCacheFunction::ClearCacheOnSetting(info);
}

Value PgPagesPerTaskSetting::GetDefault() {
	return Value::UBIGINT(PostgresBindData::DEFAULT_PAGES_PER_TASK);
}

Value PgPoolAcquireModeSetting::GetDefault() {
	return Value(dbconnector::pool::AcquireModeHelpers::ToString(dbconnector::pool::ConnectionPoolConfig().acquire_mode));
}

Value PgPoolMaxConnectionsSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().max_connections);
}

Value PgPoolWaitTimeoutMillisSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().wait_timeout_millis);
}

Value PgPoolEnableThreadLocalCacheSetting::GetDefault() {
	return Value::BOOLEAN(dbconnector::pool::ConnectionPoolConfig().tl_cache_enabled);
}

Value PgPoolMaxLifetimeMillisSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().max_lifetime_millis);
}

Value PgPoolIdleTimeoutMillisSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().idle_timeout_millis);
}

Value PgPoolEnableReaperThreadSetting::GetDefault() {
	return Value::BOOLEAN(dbconnector::pool::ConnectionPoolConfig().start_reaper_thread);
}

Value PgPoolHealthCheckQuerySetting::GetDefault() {
	return Value(dbconnector::pool::ConnectionPoolConfig().health_check_query);
}

void duckdb::RegisterPostgresScanner(BuiltinFunctions &loader) {
	// Register the OAuth bearer token hook before any connections are made
	PostgresInitOAuthHook();

	PostgresScanFunction postgres_fun;
	loader.AddFunction(postgres_fun);

	PostgresScanFunctionFilterPushdown postgres_fun_filter_pushdown;
	loader.AddFunction(postgres_fun_filter_pushdown);

	PostgresAttachFunction attach_func;
	loader.AddFunction(attach_func);

	PostgresClearCacheFunction clear_cache_func;
	loader.AddFunction(clear_cache_func);

	PostgresQueryFunction query_func;
	loader.AddFunction(query_func);

	PostgresLookupFunction lookup_func;
	loader.AddFunction(lookup_func);

	PostgresExecuteFunction execute_func;
	loader.AddFunction(execute_func);

	PostgresBinaryCopyFunction binary_copy;
	loader.AddFunction(binary_copy);

	PostgresReadBinaryFunction read_binary_func;
	loader.AddFunction(read_binary_func);

	PostgresConfigurePoolFunction configure_pool_function;
	loader.AddFunction(configure_pool_function);

	RegisterHstoreFunctions(loader);

	// Register the new type
	loader.AddSecretType(PostgresSecrets::CreateType());
	loader.AddSecretType(PostgresSecrets::CreateRdsType());

	CreateSecretFunction postgres_secret_function = {"postgres", "config", PostgresSecrets::CreateFunction};
	PostgresSecrets::SetSecretParameters(postgres_secret_function);
	loader.AddFunction(postgres_secret_function);

	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	StorageExtension::Register(config, "postgres_scanner", make_shared_ptr<PostgresStorageExtension>());

	OptimizerExtension postgres_optimizer;
	postgres_optimizer.optimize_function = PostgresOptimizer::Optimize;
	OptimizerExtension::Register(config, std::move(postgres_optimizer));

	ExtensionCallback::Register(config, make_shared_ptr<PostgresExtensionCallback>());
	for (auto &connection : ConnectionManager::Get(loader.GetDatabaseInstance()).GetConnectionList()) {
		connection->registered_state->Insert("postgres_extension", make_shared_ptr<PostgresExtensionState>());
	}

	auto &instance = loader.GetDatabaseInstance();
	auto &log_manager = instance.GetLogManager();
	log_manager.RegisterLogType(make_uniq<PostgresQueryLogType>());
}
