#include "iresearch/duckdb.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/string_util.hpp"

#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/settings.hpp"

#include <clickhouse/client.h>
#include <clickhouse/exceptions.h>

#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_types.hpp"
#include "iresearch/clickhouse/clickhouse_scanner.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_transaction.hpp"

namespace duckdb {

void ClickHouseDiscoverColumns(ClientContext &context, ClickHouseConnection &connection, const std::string &describe_sql,
                               std::vector<LogicalType> &return_types, std::vector<std::string> &names, bool binary_as_blob,
                               std::vector<bool> &stringified, std::vector<std::string> &clickhouse_types);

static std::unique_ptr<FunctionData> ClickHouseQueryBindInternal(ClientContext &context, TableFunctionBindInput &input,
                                                            std::vector<LogicalType> &return_types,
                                                            std::vector<Identifier> &names, bool lookup) {
	std::vector<std::string> column_names;
	auto bind_data = std::make_unique<ClickHouseBindData>();
	bind_data->lookup = lookup;

	auto connection_string = input.inputs[0].GetValue<std::string>();
	// Accept an attached-database alias (like postgres_query) or a raw
	// key=value connection string.
	auto db = DatabaseManager::Get(context).GetDatabase(context, Identifier(connection_string));
	if (db && db->GetCatalog().GetCatalogType() == "clickhouse") {
		auto &ch_catalog = db->GetCatalog().Cast<ClickHouseCatalog>();
		bind_data->params = ch_catalog.GetConnectionParams();
		bind_data->catalog_alias = connection_string;
	} else {
		bind_data->params = ClickHouseConnectionParams::FromConnectionString(connection_string);
	}
	auto sql = input.inputs[1].GetValue<std::string>();
	absl::StripTrailingAsciiWhitespace(&sql);
	while (!sql.empty() && sql.back() == ';') {
		sql.pop_back();
		absl::StripTrailingAsciiWhitespace(&sql);
	}

	// schema_query: an optional cheaper query with the SAME result schema, used
	// only for DESCRIBE. A caller re-issuing a large-literal query per batch
	// (e.g. the external-lookup index source) passes a tiny constant variant so
	// ClickHouse does not parse the full statement twice.
	auto schema_it = input.named_parameters.find("schema_query");
	const bool has_schema_query = schema_it != input.named_parameters.end() && !schema_it->second.IsNull();
	const auto describe_sql =
	    absl::StrCat("DESCRIBE (", has_schema_query ? StringValue::Get(schema_it->second) : sql, ")");

	Value binary_setting;
	bool binary_as_blob =
	    context.TryGetCurrentSetting("ch_binary_as_blob", binary_setting) && BooleanValue::Get(binary_setting);
	try {
		if (!bind_data->catalog_alias.empty()) {
			// The describe result is cached in the catalog (same trust model as its
			// table-metadata cache): a per-batch caller with a constant schema_query
			// pays the describe round trip once.
			auto &ch_catalog = db->GetCatalog().Cast<ClickHouseCatalog>();
			// Lease the transaction connection HERE, on the binding thread, even on
			// a describe-cache hit: the pool's thread-local cache then serves every
			// per-batch lease/release from one thread. Leaving the first lease to
			// the scan (a rotating executor thread) scatters connections across
			// thread-local caches and stalls the shared pool.
			auto &transaction = ClickHouseTransaction::Get(context, db->GetCatalog());
			auto &connection = transaction.GetConnection();
			const auto cache_key = absl::StrCat(binary_as_blob ? "1:" : "0:", describe_sql);
			ClickHouseCatalog::DescribeCacheEntry cached;
			if (ch_catalog.TryGetDescribe(cache_key, cached)) {
				column_names = cached.names;
				return_types = cached.types;
				bind_data->stringified = std::move(cached.stringified);
				bind_data->clickhouse_types = std::move(cached.clickhouse_types);
			} else {
				ClickHouseDiscoverColumns(context, connection, describe_sql, return_types, column_names, binary_as_blob,
				                          bind_data->stringified, bind_data->clickhouse_types);
				ch_catalog.StoreDescribe(
				    cache_key, ClickHouseCatalog::DescribeCacheEntry {
				                   column_names, return_types, bind_data->stringified, bind_data->clickhouse_types});
			}
		} else {
			auto connection = ClickHouseConnection::Open(bind_data->params);
			ClickHouseDiscoverColumns(context, connection, describe_sql, return_types, column_names, binary_as_blob,
			                          bind_data->stringified, bind_data->clickhouse_types);
		}
	} catch (const clickhouse::Error &e) {
		ClickHouseConnection::ThrowError("describing query", describe_sql, e);
	}

	for (auto &name : column_names) {
		names.emplace_back(name);
	}
	bind_data->names = std::move(column_names);
	bind_data->types = return_types;
	bind_data->sql = std::move(sql);
	bind_data->from_query = true;
	return std::move(bind_data);
}

static std::unique_ptr<FunctionData> ClickHouseQueryBind(ClientContext &context, TableFunctionBindInput &input,
                                                    std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return ClickHouseQueryBindInternal(context, input, return_types, names, /*lookup=*/false);
}

static std::unique_ptr<FunctionData> ClickHouseLookupBind(ClientContext &context, TableFunctionBindInput &input,
                                                     std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return ClickHouseQueryBindInternal(context, input, return_types, names, /*lookup=*/true);
}

static FunctionSignature ClickHouseQuerySignature() {
	FunctionSignature signature;
	signature.AddParameter("database", LogicalType::VARCHAR)
	    .AddParameter("sql", LogicalType::VARCHAR)
	    .WithTypedKwargs("options", [](TypedKwargs &options) { options.Add("schema_query", LogicalType::VARCHAR); });
	return signature;
}

ClickHouseQueryFunction::ClickHouseQueryFunction()
    : TableFunction("clickhouse_query", ClickHouseQuerySignature(), nullptr, ClickHouseQueryBind) {
	ClickHouseScanFunction scan_function;
	init_global = scan_function.init_global;
	function = scan_function.function;
	serialize = scan_function.serialize;
	deserialize = scan_function.deserialize;
	to_string = scan_function.to_string;
	projection_pushdown = true;
	required_capability = RoleCapability::Superuser;
}

ClickHouseLookupFunction::ClickHouseLookupFunction()
    : TableFunction("clickhouse_lookup", ClickHouseQuerySignature(), nullptr, ClickHouseLookupBind) {
	ClickHouseScanFunction scan_function;
	init_global = scan_function.init_global;
	in_out_function = ClickHouseLookupScan;
	required_capability = RoleCapability::Superuser;
}

//===--------------------------------------------------------------------===//
// clickhouse_execute
//===--------------------------------------------------------------------===//
struct ClickHouseExecuteBindData : public TableFunctionData {
	ClickHouseConnectionParams params;
	std::string sql;
};

static std::unique_ptr<FunctionData> ClickHouseExecuteBind(ClientContext &context, TableFunctionBindInput &input,
                                                      std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto bind_data = std::make_unique<ClickHouseExecuteBindData>();
	bind_data->params = ClickHouseConnectionParams::FromConnectionString(input.inputs[0].GetValue<std::string>());
	auto sql = input.inputs[1].GetValue<std::string>();
	absl::StripTrailingAsciiWhitespace(&sql);
	while (!sql.empty() && sql.back() == ';') {
		sql.pop_back();
		absl::StripTrailingAsciiWhitespace(&sql);
	}
	bind_data->sql = std::move(sql);
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
	return std::move(bind_data);
}

struct ClickHouseExecuteGlobalState : public GlobalTableFunctionState {
	bool done = false;
	idx_t MaxThreads() const override {
		return 1;
	}
};

static std::unique_ptr<GlobalTableFunctionState> ClickHouseExecuteInit(ClientContext &context,
                                                                  TableFunctionInitInput &input) {
	return std::make_unique<ClickHouseExecuteGlobalState>();
}

static void ClickHouseExecuteFunc(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<ClickHouseExecuteGlobalState>();
	if (gstate.done) {
		output.SetCardinalityUnsafe(0);
		return;
	}
	auto &bind_data = data.bind_data->Cast<ClickHouseExecuteBindData>();
	try {
		auto connection = ClickHouseConnection::Open(bind_data.params);
		connection.Execute(context, ClickHouseConnection::MakeQuery(context, bind_data.sql));
	} catch (const clickhouse::Error &e) {
		ClickHouseConnection::ThrowError("executing statement", bind_data.sql, e);
	}
	output.data[0].SetValue(0, Value::BOOLEAN(true));
	output.SetCardinalityUnsafe(1);
	gstate.done = true;
}

ClickHouseExecuteFunction::ClickHouseExecuteFunction()
    : TableFunction("clickhouse_execute", {LogicalType::VARCHAR, LogicalType::VARCHAR}, ClickHouseExecuteFunc,
                    ClickHouseExecuteBind, ClickHouseExecuteInit) {
	required_capability = RoleCapability::Superuser;
}

//===--------------------------------------------------------------------===//
// clickhouse_clear_cache
//===--------------------------------------------------------------------===//
struct ClickHouseClearCacheData : public TableFunctionData {
	bool finished = false;
};

static std::unique_ptr<FunctionData> ClickHouseClearCacheBind(ClientContext &context, TableFunctionBindInput &input,
                                                         std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return_types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
	return std::make_unique<ClickHouseClearCacheData>();
}

void ClickHouseClearCacheFunction::ClearClickHouseCaches(ClientContext &context) {
	auto databases = DatabaseManager::Get(context).GetDatabases(context);
	for (auto &db_ref : databases) {
		auto &db = *db_ref;
		auto &catalog = db.GetCatalog();
		if (catalog.GetCatalogType() != "clickhouse") {
			continue;
		}
		catalog.Cast<ClickHouseCatalog>().ClearCache();
	}
}

void ChBinaryAsBlobSetting::OnSet(SettingCallbackInfo &info, Value &parameter) {
	if (info.context) {
		ClickHouseClearCacheFunction::ClearClickHouseCaches(*info.context);
	}
}

static void ClickHouseClearCacheFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->CastNoConst<ClickHouseClearCacheData>();
	if (data.finished) {
		output.SetCardinalityUnsafe(0);
		return;
	}
	ClickHouseClearCacheFunction::ClearClickHouseCaches(context);
	output.data[0].SetValue(0, Value::BOOLEAN(true));
	output.SetCardinalityUnsafe(1);
	data.finished = true;
}

ClickHouseClearCacheFunction::ClickHouseClearCacheFunction()
    : TableFunction("clickhouse_clear_cache", {}, ClickHouseClearCacheFunc, ClickHouseClearCacheBind) {
	required_capability = RoleCapability::Superuser;
}

} // namespace duckdb
