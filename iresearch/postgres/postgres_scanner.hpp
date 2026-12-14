//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_scanner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"

#include "iresearch/database_connector/bind_data.hpp"

#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/postgres_parameters.hpp"
#include "iresearch/postgres/storage/postgres_connection_pool.hpp"

namespace duckdb {
class PostgresCatalog;
struct PostgresLocalState;
struct PostgresGlobalState;
class PostgresTransaction;

struct PostgresBindData : public dbconnector::BindData {
	static constexpr const idx_t DEFAULT_PAGES_PER_TASK = 1000;

public:
	PostgresBindData(ClientContext &context);

	std::string schema_name;
	std::string table_name;

	Identifier catalog_name;
	QualifiedName qualified_table_name;

	// required for get_bind_info and only used there
	std::weak_ptr<ClientContext> context_ptr;

	std::string sql;
	PostgresParameters params;
	idx_t pages_approx = 0;

	std::vector<PostgresType> postgres_types;
	std::vector<std::string> names;
	std::vector<LogicalType> types;

	idx_t pages_per_task = DEFAULT_PAGES_PER_TASK;
	std::string dsn;
	std::string attach_path;

	bool requires_materialization = true;
	bool can_use_main_thread = true;
	bool read_only = true;
	bool emit_ctid = false;
	bool use_transaction = true;
	bool use_text_protocol = false;
	//! Set by postgres_query's bind when the statement returns no columns (a command like DDL, or
	//! DML without RETURNING). InitGlobalState executes it and returns a single-row Success result.
	bool command_only = false;
	//! Set by postgres_lookup's bind: the statement is prepared once on a connection pinned
	//! for the scan's lifetime and executed per input key chunk, key columns encoded as
	//! binary array parameters straight from the vectors.
	bool lookup = false;
	bool plain_query = false;
	std::vector<Oid> lookup_param_types;
	idx_t max_threads = 1;
	PostgresTypeConfig type_config;

	dbconnector::optimizer::OrderByAndLimitBindData order_by_and_limit_bind_data;
	dbconnector::optimizer::AggregateBindData aggregate_bind_data;

public:
	void SetTablePages(idx_t approx_num_pages);

	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<PostgresBindData>(*this);
	}
	bool Equals(const FunctionData &other_p) const override {
		return false;
	}

	dbconnector::optimizer::OrderByAndLimitBindData &GetOrderByAndLimitBindData() override {
		return order_by_and_limit_bind_data;
	}

	dbconnector::optimizer::AggregateBindData &GetAggregateBindData() override {
		return aggregate_bind_data;
	}
};

class PostgresAttachFunction : public TableFunction {
public:
	PostgresAttachFunction();
};

class PostgresScanFunction : public TableFunction {
public:
	PostgresScanFunction();

	static void PrepareBind(PostgresVersion version, ClientContext &context, PostgresBindData &bind,
	                        int64_t approx_num_pages, optional_ptr<PostgresCatalog> pg_catalog);
};

class PostgresScanFunctionFilterPushdown : public TableFunction {
public:
	PostgresScanFunctionFilterPushdown();
};

class PostgresClearCacheFunction : public TableFunction {
public:
	PostgresClearCacheFunction();

	static void ClearCacheOnSetting(ClientContext &context, SetScope scope, Value &parameter);
	static void ClearPostgresCaches(ClientContext &context);
};

class PostgresQueryFunction : public TableFunction {
public:
	PostgresQueryFunction();
};

//! The value-addressed materialization TF (the parquet-lookup analogue for a remote
//! postgres): binds like postgres_query but with $-parameters resolved as per-call key
//! columns, taken as the in_out_function input chunk.
class PostgresLookupFunction : public TableFunction {
public:
	PostgresLookupFunction();
};

OperatorResultType PostgresLookupScan(ExecutionContext &context, TableFunctionInput &data, DataChunk &keys,
                                      DataChunk &output);

class PostgresExecuteFunction : public TableFunction {
public:
	PostgresExecuteFunction();
};

} // namespace duckdb
