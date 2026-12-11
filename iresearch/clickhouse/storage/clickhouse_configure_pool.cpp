#include "iresearch/clickhouse/storage/clickhouse_connection_pool.hpp"

#include <memory>

#include "iresearch/function/table_function.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"

#include "iresearch/database_connector/functions/configure_pool.hpp"

#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"

// The postgres_configure_pool mirror: clickhouse_configure_pool([catalog_name],
// [pool options...]) reconfigures a live catalog's connection pool and reports
// every ClickHouse pool's state. No health_check_query column/option -- the
// ClickHouse health check is the protocol-level Ping(), not a SQL query.

namespace duckdb {

using dbconnector::functions::ConfigurePool;

static void AddColumn(vector<LogicalType> &return_types, vector<Identifier> &names, std::string_view col_name,
                      LogicalType col_type) {
	names.emplace_back(col_name);
	return_types.emplace_back(col_type);
}

static unique_ptr<FunctionData> ConfigurePoolBind(ClientContext &context, TableFunctionBindInput &input,
                                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	AddColumn(return_types, names, "catalog_name", LogicalType::VARCHAR);
	AddColumn(return_types, names, "acquire_mode", LogicalType::VARCHAR);
	AddColumn(return_types, names, "available_connections", LogicalType::UBIGINT);
	AddColumn(return_types, names, "max_connections", LogicalType::UBIGINT);
	AddColumn(return_types, names, "wait_timeout_millis", LogicalType::UBIGINT);
	AddColumn(return_types, names, "cache_hits", LogicalType::UBIGINT);
	AddColumn(return_types, names, "cache_misses", LogicalType::UBIGINT);
	AddColumn(return_types, names, "try_failures", LogicalType::UBIGINT);
	AddColumn(return_types, names, "thread_local_cache_enabled", LogicalType::BOOLEAN);
	AddColumn(return_types, names, "thread_local_cache_hits", LogicalType::UBIGINT);
	AddColumn(return_types, names, "thread_local_cache_misses", LogicalType::UBIGINT);
	AddColumn(return_types, names, "max_lifetime_millis", LogicalType::UBIGINT);
	AddColumn(return_types, names, "idle_timeout_millis", LogicalType::UBIGINT);
	AddColumn(return_types, names, "reaper_thread_running", LogicalType::BOOLEAN);
	AddColumn(return_types, names, "reaper_thread_period_millis", LogicalType::UBIGINT);

	return make_uniq<ConfigurePool::BindData>(input.named_parameters);
}

static void ConfigurePoolFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &bdata = input.bind_data->Cast<ConfigurePool::BindData>();
	auto &lstate = input.local_state->Cast<ConfigurePool::LocalState>();

	if (lstate.exec_state == ConfigurePool::ExecState::EXHAUSTED) {
		output.SetChildCardinality(0);
		return;
	}

	// collect pools
	vector<string> cat_names;
	vector<shared_ptr<ClickHouseConnectionPool>> pools;
	auto databases = DatabaseManager::Get(context).GetDatabases(context);
	for (auto &db_ref : databases) {
		auto &db = *db_ref;
		auto &catalog = db.GetCatalog();
		if (catalog.GetCatalogType() != "clickhouse") {
			continue;
		}
		if (!bdata.catalog_name.second && catalog.GetName() != bdata.catalog_name.first) {
			continue;
		}
		cat_names.push_back(catalog.GetName().GetIdentifierName());
		shared_ptr<ClickHouseConnectionPool> pool = catalog.Cast<ClickHouseCatalog>().GetConnectionPoolPtr();
		pools.emplace_back(std::move(pool));
	}

	if (!bdata.catalog_name.second && pools.size() == 0) {
		throw InvalidInputException("Catalog not found, name: '%s'", bdata.catalog_name.first);
	}

	// configure the single pool if specified
	if (!bdata.catalog_name.second && pools.size() > 0) {
		auto &pool = pools.at(0);
		if (!bdata.acquire_mode.second) {
			pool->SetAcquireMode(bdata.acquire_mode.first);
		}
		if (!bdata.max_connections.second) {
			pool->SetMaxConnections(bdata.max_connections.first);
		}
		if (!bdata.wait_timeout_millis.second) {
			pool->SetWaitTimeoutMillis(bdata.wait_timeout_millis.first);
		}
		if (!bdata.enable_thread_local_cache.second) {
			pool->SetThreadLocalCacheEnabled(bdata.enable_thread_local_cache.first);
		}
		if (!bdata.max_lifetime_millis.second) {
			pool->SetMaxLifetimeMillis(bdata.max_lifetime_millis.first);
		}
		if (!bdata.idle_timeout_millis.second) {
			pool->SetIdleTimeoutMillis(bdata.idle_timeout_millis.first);
		}
		if (!bdata.enable_reaper_thread.second) {
			if (bdata.enable_reaper_thread.first) {
				pool->EnsureReaperRunning();
			} else {
				pool->ShutdownReaper();
			}
		}
	}

	// set results
	idx_t row_idx = 0;
	for (auto &pool : pools) {
		idx_t col_idx = 0;
		output.data[col_idx++].SetValue(row_idx, Value(std::move(cat_names.at(row_idx))));
		output.data[col_idx++].SetValue(row_idx,
		                                Value(dbconnector::pool::AcquireModeHelpers::ToString(pool->GetAcquireMode())));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetAvailableConnections()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetMaxConnections()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetWaitTimeoutMillis()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetCacheHits()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetCacheMisses()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetTryFailures()));
		output.data[col_idx++].SetValue(row_idx, Value::BOOLEAN(pool->IsThreadLocalCacheEnabled()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetThreadLocalCacheHits()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetThreadLocalCacheMisses()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetMaxLifetimeMillis()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetIdleTimeoutMillis()));
		output.data[col_idx++].SetValue(row_idx, Value::BOOLEAN(pool->IsReaperRunning()));
		output.data[col_idx++].SetValue(row_idx, Value::UBIGINT(pool->GetReaperPeriodMillis()));
		row_idx++;
	}

	output.SetChildCardinality(row_idx);
	lstate.exec_state = ConfigurePool::ExecState::EXHAUSTED;
}

ClickHouseConfigurePoolFunction::ClickHouseConfigurePoolFunction()
    : TableFunction("clickhouse_configure_pool", vector<LogicalType>(), ConfigurePoolFunction, ConfigurePoolBind,
                    ConfigurePool::InitGlobalState, ConfigurePool::InitLocalState) {
	required_capability = RoleCapability::Superuser;
	GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("catalog_name", LogicalType::VARCHAR)
		    .Add("acquire_mode", LogicalType::VARCHAR)
		    .Add("max_connections", LogicalType::UBIGINT)
		    .Add("wait_timeout_millis", LogicalType::UBIGINT)
		    .Add("enable_thread_local_cache", LogicalType::BOOLEAN)
		    .Add("max_lifetime_millis", LogicalType::UBIGINT)
		    .Add("idle_timeout_millis", LogicalType::UBIGINT)
		    .Add("enable_reaper_thread", LogicalType::BOOLEAN);
	});
}

} // namespace duckdb
