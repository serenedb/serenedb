#include "server/database/engine.hpp"
#include "server/database/logging/log_manager.hpp"
#include "server/database/config.hpp"

#include <absl/strings/str_cat.h>

#include "server/remote/postgres/scanner.hpp"
#include "server/remote/postgres/storage.hpp"
#include "server/remote/postgres/secrets.hpp"

#include "server/catalog/catalog.hpp"
#include "server/parser/parsed_data/create_table_function_info.hpp"
#include "server/function/built_in_functions.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/database/manager.hpp"
#include "server/database/attached_database.hpp"
#include "server/remote/postgres/storage/catalog.hpp"
#include "server/remote/postgres/storage/connection_pool.hpp"
#include "server/remote/postgres/storage/optimizer.hpp"
#include "server/session/client_context.hpp"
#include "server/remote/postgres/logging.hpp"
#include "server/remote/postgres/hstore.hpp"
#include "server/remote/postgres/oauth.hpp"
#include "server/database/builtins.hpp"
#include "server/session/settings/settings.hpp"

using namespace duckdb;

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
		if (!query.empty() && query.find("${SCHEMA}") == std::string::npos) {
			throw InvalidInputException("pg_staleness_query must contain a ${SCHEMA} placeholder");
		}
	}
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

	PostgresConfigurePoolFunction configure_pool_function;
	loader.AddFunction(configure_pool_function);

	RegisterHstoreFunctions(loader);

	// Register the new type
	loader.AddSecretType(PostgresSecrets::CreateType());
	loader.AddSecretType(PostgresSecrets::CreateRdsType());

	CreateSecretFunction postgres_secret_function = {"postgres", "config", PostgresSecrets::CreateFunction};
	PostgresSecrets::SetSecretParameters(postgres_secret_function);
	loader.AddFunction(postgres_secret_function);

	auto &instance = loader.GetDatabaseInstance();
	auto &log_manager = instance.GetLogManager();
	log_manager.RegisterLogType(std::make_unique<PostgresQueryLogType>());
}

StorageExtension &duckdb::PostgresStorage() {
	static PostgresStorageExtension storage;
	return storage;
}

void duckdb::ClearPostgresCaches(ClientContext &context) {
	PostgresClearCacheFunction::ClearPostgresCaches(context);
}
