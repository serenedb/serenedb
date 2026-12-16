#include "iresearch/duckdb.hpp"

#include "iresearch/logging/log_manager.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/main/client_context.hpp"

#include "iresearch/clickhouse/clickhouse_logging.hpp"
#include "iresearch/clickhouse/clickhouse_scanner.hpp"
#include "iresearch/clickhouse/clickhouse_filter_pushdown.hpp"
#include "iresearch/clickhouse/clickhouse_secrets.hpp"
#include "iresearch/clickhouse/clickhouse_storage.hpp"
#include "iresearch/clickhouse/storage/clickhouse_connection_pool.hpp"
#include "iresearch/clickhouse/storage/clickhouse_optimizer.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/settings.hpp"

using namespace duckdb;

void ChConnectionCacheSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	ClickHouseConnection::SetConnectionCache(BooleanValue::Get(parameter));
}

Value ChPoolAcquireModeSetting::GetDefault() {
	return Value(dbconnector::pool::AcquireModeHelpers::ToString(dbconnector::pool::ConnectionPoolConfig().acquire_mode));
}

Value ChPoolMaxConnectionsSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().max_connections);
}

Value ChPoolWaitTimeoutMillisSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().wait_timeout_millis);
}

Value ChPoolEnableThreadLocalCacheSetting::GetDefault() {
	return Value::BOOLEAN(dbconnector::pool::ConnectionPoolConfig().tl_cache_enabled);
}

Value ChPoolMaxLifetimeMillisSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().max_lifetime_millis);
}

Value ChPoolIdleTimeoutMillisSetting::GetDefault() {
	return Value::UBIGINT(dbconnector::pool::ConnectionPoolConfig().idle_timeout_millis);
}

Value ChPoolEnableReaperThreadSetting::GetDefault() {
	return Value::BOOLEAN(dbconnector::pool::ConnectionPoolConfig().start_reaper_thread);
}

void duckdb::RegisterClickhouseScanner(BuiltinFunctions &loader) {
	ClickHouseScanFunction clickhouse_fun;
	loader.AddFunction(clickhouse_fun);

	ClickHouseScanFunctionFilterPushdown clickhouse_fun_filter_pushdown;
	loader.AddFunction(clickhouse_fun_filter_pushdown);

	ClickHouseQueryFunction query_func;
	loader.AddFunction(query_func);

	ClickHouseLookupFunction lookup_func;
	loader.AddFunction(lookup_func);

	ClickHouseExecuteFunction execute_func;
	loader.AddFunction(execute_func);

	ClickHouseClearCacheFunction clear_cache_func;
	loader.AddFunction(clear_cache_func);

	ClickHouseConfigurePoolFunction configure_pool_func;
	loader.AddFunction(configure_pool_func);

	loader.AddSecretType(ClickHouseSecrets::CreateType());

	CreateSecretFunction secret_fn = {"clickhouse", "config", ClickHouseSecrets::CreateFunction};
	ClickHouseSecrets::SetSecretParameters(secret_fn);
	loader.AddFunction(secret_fn);

	loader.GetDatabaseInstance().GetLogManager().RegisterLogType(std::make_unique<ClickHouseQueryLogType>());
}

StorageExtension &duckdb::ClickHouseStorage() {
	static ClickHouseStorageExtension storage;
	return storage;
}

void duckdb::ClearClickHouseCaches(ClientContext &context) {
	ClickHouseClearCacheFunction::ClearClickHouseCaches(context);
}
