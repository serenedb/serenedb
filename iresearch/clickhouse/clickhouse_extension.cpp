#include "iresearch/duckdb.hpp"

#include "iresearch/logging/log_manager.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_state.hpp"
#include "iresearch/planner/extension_callback.hpp"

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

// Auto-recover from remote schema drift: a COLUMN_NOT_FOUND binder error against
// a stale cached ClickHouse catalog clears the caches and retries once, so a
// column added/dropped on the server doesn't force a manual clickhouse_clear_cache.
// Mirrors PostgresExtensionState / PostgresExtensionCallback.
class ClickHouseExtensionState : public ClientContextState {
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
		if (entry == extra_info.end() || entry->second != "COLUMN_NOT_FOUND") {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		ClickHouseClearCacheFunction::ClearClickHouseCaches(context);
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}
};

class ClickHouseExtensionCallback : public ExtensionCallback {
public:
	void OnConnectionOpened(ClientContext &context) override {
		context.registered_state->Insert("clickhouse_extension", make_shared_ptr<ClickHouseExtensionState>());
	}
};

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

	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	StorageExtension::Register(config, "clickhouse", make_shared_ptr<ClickHouseStorageExtension>());

	loader.GetDatabaseInstance().GetLogManager().RegisterLogType(make_uniq<ClickHouseQueryLogType>());

	// Shared dbconnector ORDER BY / LIMIT / TOP_N pushdown (with CH safety vetoes).
	OptimizerExtension clickhouse_optimizer;
	clickhouse_optimizer.optimize_function = ClickHouseOptimizer::Optimize;
	OptimizerExtension::Register(config, std::move(clickhouse_optimizer));

	// Rebind-on-stale-schema recovery (registers ClickHouseExtensionState per connection).
	ExtensionCallback::Register(config, make_shared_ptr<ClickHouseExtensionCallback>());
}
