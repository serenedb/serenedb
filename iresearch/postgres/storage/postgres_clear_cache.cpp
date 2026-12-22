#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"

#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"

namespace duckdb {

struct ClearCacheFunctionData : public TableFunctionData {
	bool finished = false;
};

static std::unique_ptr<FunctionData> ClearCacheBind(ClientContext &context, TableFunctionBindInput &input,
                                               std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = std::make_unique<ClearCacheFunctionData>();
	return_types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
	return std::move(result);
}

void PostgresClearCacheFunction::ClearPostgresCaches(ClientContext &context) {
	auto databases = DatabaseManager::Get(context).GetDatabases(context);
	for (auto &db_ref : databases) {
		auto &db = *db_ref;
		auto &catalog = db.GetCatalog();
		if (catalog.GetCatalogType() != "postgres") {
			continue;
		}
		catalog.Cast<PostgresCatalog>().ClearCache();
	}
	context.BumpBindingGeneration();
}

static void ClearCacheFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->CastNoConst<ClearCacheFunctionData>();
	if (data.finished) {
		return;
	}
	PostgresClearCacheFunction::ClearPostgresCaches(context);
	data.finished = true;
}

void PostgresClearCacheFunction::ClearCacheOnSetting(SettingCallbackInfo &info) {
	if (info.context) {
		PostgresClearCacheFunction::ClearPostgresCaches(*info.context);
	}
}

PostgresClearCacheFunction::PostgresClearCacheFunction()
    : TableFunction("pg_clear_cache", {}, ClearCacheFunction, ClearCacheBind) {
	required_capability = RoleCapability::Superuser;
}
} // namespace duckdb
