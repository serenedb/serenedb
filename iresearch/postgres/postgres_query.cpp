#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/strings/ascii.h>

#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/postgres/postgres_parameters.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"

namespace duckdb {

static bool ExtractFlag(TableFunctionBindInput &input, std::string_view name, bool default_val) {
	auto it = input.named_parameters.find(name);
	if (it != input.named_parameters.end()) {
		Value &bool_val = it->second;
		if (!bool_val.IsNull()) {
			return BooleanValue::Get(bool_val);
		}
	}
	return default_val;
}

static std::unique_ptr<FunctionData> BindDML(ClientContext &context, TableFunctionBindInput &input,
                                        std::vector<LogicalType> &return_types, std::vector<Identifier> &names,
                                        PostgresCatalog &pg_catalog, PostgresConnection &con, std::string sql,
                                        bool use_transaction, PostgresParameters params = PostgresParameters()) {
	// The statement returns no result columns: it's a command (DDL, or DML without RETURNING).
	// Instead of failing, run it as a command and return a single-row Success result. We reuse
	// the prepare/describe just done — no extra round-trip — and defer execution to
	// InitGlobalState (execution time, not bind, so EXPLAIN does not run it).
	auto result = std::make_unique<PostgresBindData>(context);
	result->command_only = true;
	if (ExtractFlag(input, "suppress_dml_output", false)) {
		// This invocation wraps a command with no result set (DDL, or DML without RETURNING). Tell the
		// binder via the return-type modifier so that when this is routed through CONNECT the outer
		// statement is reported as NOTHING and displays like a native command (no spurious result table).
		input.table_function.call_return_type = StatementReturnType::NOTHING;
	}
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back(Identifier("rowcount"));
	result->catalog_name = pg_catalog.GetName();
	result->dsn = con.GetDSN();
	result->types = return_types;
	result->names.emplace_back(names[0].GetIdentifierName());
	result->read_only = false;
	result->sql = std::move(sql);
	result->params = std::move(params);
	result->use_transaction = use_transaction;
	PostgresScanFunction::PrepareBind(pg_catalog.GetPostgresVersion(), context, *result, 0, pg_catalog);
	return std::move(result);
}

static std::unique_ptr<FunctionData> PGQueryBind(ClientContext &context, TableFunctionBindInput &input,
                                            std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	if (input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
		throw BinderException("Parameters to postgres_query cannot be NULL");
	}

	// look up the database to query
	auto db_name = input.inputs[0].GetValue<std::string>();
	auto &db_manager = DatabaseManager::Get(context);
	auto db = db_manager.GetDatabase(context, Identifier(db_name));
	if (!db) {
		throw BinderException("Failed to find attached database \"%s\" referenced in postgres_query", db_name);
	}
	auto &catalog = db->GetCatalog();
	if (catalog.GetCatalogType() != "postgres") {
		throw BinderException("Attached database \"%s\" does not refer to a Postgres database", db_name);
	}
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	auto &transaction = Transaction::Get(context, catalog).Cast<PostgresTransaction>();
	auto sql = input.inputs[1].GetValue<std::string>();
	// strip any trailing semicolons
	absl::StripTrailingAsciiWhitespace(&sql);
	while (!sql.empty() && sql.back() == ';') {
		sql.pop_back();
		absl::StripTrailingAsciiWhitespace(&sql);
	}

	bool use_transaction = ExtractFlag(input, "use_transaction", true);

	std::vector<Value> param_values;
	auto params_it = input.named_parameters.find("params");
	if (params_it != input.named_parameters.end()) {
		Value &struct_val = params_it->second;
		if (struct_val.IsNull()) {
			throw BinderException("Parameters to postgres_query cannot be NULL");
		}
		if (struct_val.type().id() != LogicalTypeId::STRUCT && struct_val.type().id() != LogicalTypeId::TUPLE) {
			throw BinderException("Query parameters must be specified in a STRUCT");
		}
		param_values = StructValue::GetChildren(struct_val);
	}

	auto &con = use_transaction ? transaction.GetConnection() : transaction.GetConnectionWithoutTransaction();

	if (!ExtractFlag(input, "prepare", true)) {
		if (param_values.size() > 0) {
			throw BinderException("query parameters cannot be used with 'prepare=FALSE'");
		}
		return BindDML(context, input, return_types, names, pg_catalog, con, std::move(sql), use_transaction);
	}

	auto result = std::make_unique<PostgresBindData>(context);
	auto type_config = PostgresTypeConfig::FromContext(context);
	std::vector<Oid> param_types;
	PostgresCatalog::DescribeCacheEntry cached;
	if (pg_catalog.TryGetDescribe(sql, cached)) {
		if (cached.param_types.size() != param_values.size()) {
			throw BinderException("Incorrect number of parameters specified, expected: %zu, actual: %zu, query: \"%s\"",
			                      cached.param_types.size(), param_values.size(), sql);
		}
		names = std::move(cached.names);
		return_types = std::move(cached.types);
		result->postgres_types = std::move(cached.postgres_types);
		param_types = std::move(cached.param_types);
	} else {
		auto &conn = con.GetConn();
		irs::pg::Result described;
		auto start = std::chrono::steady_clock::now();
		const bool prepared = conn.Describe(sql, described);
		PostgresConnection::LogQuery(context, sql, start);
		if (!prepared) {
			throw BinderException("Failed to prepare query \"%s\": %s", sql, conn.ErrorText());
		}
		const auto fields = described.Fields();
		const auto described_params = described.ParameterTypes();
		const idx_t nparams = described_params.size();
		if (fields.empty()) {
			if (nparams != param_values.size()) {
				throw BinderException(
				    "Incorrect number of parameters specified, expected: %llu, actual: %zu, query: \"%s\"", nparams,
				    param_values.size(), sql);
			}
			PostgresParameters command_params;
			if (!param_values.empty()) {
				command_params =
				    PostgresParameters(context, std::vector<Oid>(described_params.begin(), described_params.end()),
				                       std::move(param_values));
			}
			return BindDML(context, input, return_types, names, pg_catalog, con, std::move(sql), use_transaction,
			               std::move(command_params));
		}
		irs::containers::ReserveMore(names, fields.size());
		irs::containers::ReserveMore(result->postgres_types, fields.size());
		irs::containers::ReserveMore(return_types, fields.size());
		for (const auto &field : fields) {
			PostgresType postgres_type;
			postgres_type.oid = field.type;
			PostgresTypeData type_data;
			type_data.type_oid = field.type;
			type_data.type_modifier = field.modifier;
			auto converted_type = PostgresUtils::TypeToLogicalType(nullptr, nullptr, type_data, postgres_type);
			result->postgres_types.push_back(postgres_type);
			return_types.emplace_back(converted_type);
			names.emplace_back(field.name);
		}
		if (nparams != param_values.size()) {
			throw BinderException("Incorrect number of parameters specified, expected: %llu, actual: %zu, query: \"%s\"",
			                      nparams, param_values.size(), sql);
		}
		param_types.assign(described_params.begin(), described_params.end());
		pg_catalog.StoreDescribe(
		    sql, PostgresCatalog::DescribeCacheEntry {names, return_types, result->postgres_types, param_types});
	}

	// set up the bind data
	result->type_config = type_config;
	result->catalog_name = pg_catalog.GetName();
	result->dsn = con.GetDSN();
	result->types = return_types;
	irs::containers::ReserveMore(result->names, names.size());
	for (auto &nm : names) {
		result->names.emplace_back(nm.GetIdentifierName());
	}
	result->read_only = false;
	result->sql = std::move(sql);
	result->params = PostgresParameters(context, std::move(param_types), std::move(param_values));
	result->use_transaction = use_transaction;
	PostgresScanFunction::PrepareBind(pg_catalog.GetPostgresVersion(), context, *result, 0, pg_catalog);
	return std::move(result);
}

static std::unique_ptr<FunctionData> PGExecuteBind(ClientContext &context, TableFunctionBindInput &input,
                                              std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = PGQueryBind(context, input, return_types, names);
	result->Cast<PostgresBindData>().plain_query = true;
	return result;
}

static FunctionSignature PostgresQuerySignature(bool suppress_dml_output) {
	FunctionSignature signature;
	signature.AddParameter("database", LogicalType::VARCHAR)
	    .AddParameter("sql", LogicalType::VARCHAR)
	    .WithTypedKwargs("options", [&](TypedKwargs &options) {
		    options.Add("use_transaction", LogicalType::BOOLEAN).Add("params", LogicalType::ANY);
		    if (suppress_dml_output) {
			    options.Add("suppress_dml_output", LogicalType::BOOLEAN);
		    }
		    options.Add("prepare", LogicalType::BOOLEAN);
	    });
	return signature;
}

PostgresQueryFunction::PostgresQueryFunction()
    : TableFunction("postgres_query", PostgresQuerySignature(true), nullptr, PGQueryBind) {
	required_capability = RoleCapability::Superuser;
	PostgresScanFunction scan_function;
	init_global = scan_function.init_global;
	init_local = scan_function.init_local;
	function = scan_function.function;
	projection_pushdown = true;
	global_initialization = TableFunctionInitialization::INITIALIZE_ON_SCHEDULE;
}

PostgresExecuteFunction::PostgresExecuteFunction()
    : TableFunction("postgres_execute", PostgresQuerySignature(false), nullptr, PGExecuteBind) {
	required_capability = RoleCapability::Superuser;
	PostgresScanFunction scan_function;
	init_global = scan_function.init_global;
	init_local = scan_function.init_local;
	function = scan_function.function;
	projection_pushdown = true;
	global_initialization = TableFunctionInitialization::INITIALIZE_ON_SCHEDULE;
}

} // namespace duckdb
