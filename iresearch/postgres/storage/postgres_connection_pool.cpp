#include "iresearch/postgres/storage/postgres_connection_pool.hpp"

#include <memory>
#include <thread>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/function/table_function.hpp"

#include "iresearch/database_connector/functions/configure_pool.hpp"

#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

using dbconnector::functions::ConfigurePool;

PostgresConnectionPool::PostgresConnectionPool(PostgresCatalog &postgres_catalog, ClientContext &context)
    : dbconnector::pool::ConnectionPool<PostgresConnection>(CreateConfig(context)), postgres_catalog(postgres_catalog) {
}

bool PostgresConnectionPool::TryGetConnection(PostgresPoolConnection &connection) {
	PostgresPoolConnection acquired = PoolEnabled() ? TryAcquire() : ForceAcquire();
	if (!acquired) {
		return false;
	}
	connection = std::move(acquired);
	return true;
}

std::unique_ptr<PostgresConnection> PostgresConnectionPool::CreateNewConnection() {
	auto conn = PostgresConnection::Open(postgres_catalog.GetConnectionString(), postgres_catalog.attach_path);
	return std::make_unique<PostgresConnection>(std::move(conn));
}

bool PostgresConnectionPool::CheckConnectionHealthy(PostgresConnection &conn) {
	if (!conn.IsOpen()) {
		return false;
	}
	std::string query = GetHealthCheckQuery();
	return conn.PingServer(query);
}

void PostgresConnectionPool::ResetConnection(PostgresConnection &conn) {
	std::string query = GetHealthCheckQuery();
	conn.Reset(query);
}

dbconnector::pool::ConnectionPoolConfig PostgresConnectionPool::CreateConfig(ClientContext &ctx) {
	dbconnector::pool::ConnectionPoolConfig config;

	{
		Value mode_val;
		if (ctx.TryGetCurrentSetting("pg_pool_acquire_mode", mode_val)) {
			config.acquire_mode = dbconnector::pool::AcquireModeHelpers::FromString(mode_val.ToString());
		}
	}
	{
		Value val;
		if (ctx.TryGetCurrentSetting("pg_pool_max_connections", val) && !val.IsNull()) {
			config.max_connections = UBigIntValue::Get(val);
		}
	}
	{
		Value val;
		if (ctx.TryGetCurrentSetting("pg_pool_wait_timeout_millis", val) && !val.IsNull()) {
			config.wait_timeout_millis = UBigIntValue::Get(val);
		}
	}
	{
		Value val;
		if (ctx.TryGetCurrentSetting("pg_pool_enable_thread_local_cache", val) && !val.IsNull()) {
			config.tl_cache_enabled = BooleanValue::Get(val);
		}
	}
	{
		Value val;
		if (ctx.TryGetCurrentSetting("pg_pool_max_lifetime_millis", val) && !val.IsNull()) {
			config.max_lifetime_millis = UBigIntValue::Get(val);
		}
	}
	{
		Value val;
		if (ctx.TryGetCurrentSetting("pg_pool_idle_timeout_millis", val) && !val.IsNull()) {
			config.idle_timeout_millis = UBigIntValue::Get(val);
		}
	}
	{
		Value val;
		if (ctx.TryGetCurrentSetting("pg_pool_enable_reaper_thread", val) && !val.IsNull()) {
			config.start_reaper_thread = BooleanValue::Get(val);
		}
	}
	{
		Value val;
		if (ctx.TryGetCurrentSetting("pg_pool_health_check_query", val) && !val.IsNull()) {
			config.health_check_query = StringValue::Get(val);
		}
	}

	return config;
}

bool PostgresConnectionPool::PoolEnabled() {
	return GetMaxConnections() > 0;
}

void PgPoolAcquireModeSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	dbconnector::pool::AcquireMode mode = dbconnector::pool::AcquireModeHelpers::FromString(parameter.ToString());
	if (mode != dbconnector::pool::AcquireMode::FORCE) {
		Value pool_size_val;
		if (info.config.TryGetCurrentSetting(PgPoolMaxConnectionsSetting::Name, pool_size_val)) {
			auto pool_size = pool_size_val.GetValue<uint64_t>();
			if (pool_size == 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("pg_pool_pool_acquire_mode='", dbconnector::pool::AcquireModeHelpers::ToString(mode),
				                        "' requires pg_pool_max_connections > 0 (pooling enabled)"));
			}
		}
	}
}

static std::shared_ptr<PostgresConnectionPool> GetConnnectionPoolFromCatalog(Catalog &catalog) {
	if (catalog.GetCatalogType() != "postgres") {
		return nullptr;
	}
	return catalog.Cast<PostgresCatalog>().GetConnectionPoolPtr();
}

PostgresConfigurePoolFunction::PostgresConfigurePoolFunction()
    : TableFunction("postgres_configure_pool", std::vector<LogicalType>(),
                    ConfigurePool::Function<PostgresConnection, GetConnnectionPoolFromCatalog>, ConfigurePool::Bind,
                    ConfigurePool::InitGlobalState, ConfigurePool::InitLocalState) {
	required_capability = RoleCapability::Superuser;
	GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		for (auto &en : ConfigurePool::NamedParameters()) {
			options.Add(en.first, en.second);
		}
	});
}

} // namespace duckdb
