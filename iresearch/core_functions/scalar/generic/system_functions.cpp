#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/transaction/transaction.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

namespace {

// current_query
void CurrentQueryFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	Value val(state.GetContext().GetCurrentQuery());
	result.Reference(val, count_t(input.size()));
}

template <class VISIT>
bool VisitUsableSearchPath(ClientContext &context, const CatalogSearchPath &search_path, const RoleAccess &role,
                           VISIT &&visit) {
	auto current_catalog = DatabaseManager::GetDefaultDatabase(context);
	bool searched_current_catalog = false;
	for (auto &entry : search_path.GetResolvedSetPaths()) {
		if (!entry.GetCatalog().empty() && entry.GetCatalog() != current_catalog) {
			continue;
		}
		searched_current_catalog = true;
		auto schema_entry =
		    Catalog::GetSchema(context, entry.GetCatalog(), entry.GetSchema(), OnEntryNotFound::RETURN_NULL);
		if (schema_entry && Check<AclMode::Usage>(context, role, *schema_entry) && !visit(entry.GetSchema())) {
			break;
		}
	}
	return searched_current_catalog;
}

const CatalogSearchPath &SearchPathOf(ClientContext &context, const std::shared_ptr<CatalogSearchPath> &function_path) {
	return function_path ? *function_path : *ClientData::Get(context).catalog_search_path;
}

// current_database
void CurrentDatabaseFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	Value val(DatabaseManager::GetDefaultDatabase(state.GetContext()));
	result.Reference(val, count_t(input.size()));
}

struct CurrentSchemasBindData : public FunctionData {
	explicit CurrentSchemasBindData(Value result_value) : result(std::move(result_value)) {
	}

	Value result;

public:
	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<CurrentSchemasBindData>(result);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<CurrentSchemasBindData>();
		return Value::NotDistinctFrom(result, other.result);
	}
};

std::unique_ptr<FunctionData> CurrentSchemasBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	if (arguments[0]->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH), ERR_MSG("current_schemas requires a boolean input"));
	}
	Value schema_value = input.GetConstant(0);
	Value result_val;
	if (schema_value.IsNull()) {
		// null
		result_val = Value(LogicalType::LIST(LogicalType::VARCHAR));
	} else {
		auto implicit_schemas = BooleanValue::Get(schema_value);
		std::vector<Value> schema_list;
		auto &search_path = SearchPathOf(
		    context, input.HasBinder() ? input.GetBinder().EntryRetriever().FunctionSearchPath() : nullptr);
		// PG-compliant implicit prefix: pg_temp (if the session has any temp
		// objects), then pg_catalog. Then user-set schemas in the current DB.
		if (implicit_schemas) {
			auto temp_db = DatabaseManager::Get(context).GetDatabase(context, TEMP_CATALOG);
			if (temp_db) {
				// Sentinel exception to abort Scan on the first hit. SchemaCatalogEntry::Scan
				// has no early-exit callback, so throw/catch is the cheapest way to bail out.
				struct FoundTempObject : std::exception {};
				bool has_temp_objects = false;
				try {
					for (auto &schema_ref : temp_db->GetCatalog().GetSchemas(context)) {
						schema_ref.get().Scan(context, CatalogType::TABLE_ENTRY, [](CatalogEntry &entry) {
							if (!entry.internal) {
								throw FoundTempObject {};
							}
						});
					}
				} catch (FoundTempObject &) {
					has_temp_objects = true;
				}
				if (has_temp_objects) {
					schema_list.emplace_back("pg_temp");
				}
			}
			auto &set_paths = search_path.GetSetPaths();
			if (absl::c_none_of(set_paths,
			                    [](const CatalogSearchEntry &entry) { return entry.GetSchema() == "pg_catalog"; })) {
				schema_list.emplace_back("pg_catalog");
			}
		}
		VisitUsableSearchPath(context, search_path, input.Role(), [&](const Identifier &schema) {
			schema_list.emplace_back(schema);
			return true;
		});
		result_val = Value::LIST(LogicalType::VARCHAR, schema_list);
	}
	return std::make_unique<CurrentSchemasBindData>(std::move(result_val));
}

// current_schemas
void CurrentSchemasFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CurrentSchemasBindData>();
	result.Reference(info.result, count_t(input.size()));
}

std::unique_ptr<FunctionData> CurrentSchemaBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &search_path =
	    SearchPathOf(context, input.HasBinder() ? input.GetBinder().EntryRetriever().FunctionSearchPath() : nullptr);
	Value schema(LogicalType::VARCHAR);
	const bool searched_current_catalog =
	    VisitUsableSearchPath(context, search_path, input.Role(), [&](const Identifier &name) {
		    schema = Value(name);
		    return false;
	    });
	if (schema.IsNull() && !searched_current_catalog) {
		auto current_catalog = DatabaseManager::GetDefaultDatabase(context);
		auto default_schema = search_path.GetDefaultSchema(context, current_catalog);
		if (default_schema &&
		    Catalog::GetSchema(NoCheck, context, current_catalog, *default_schema, OnEntryNotFound::RETURN_NULL)) {
			schema = Value(*default_schema);
		}
	}
	return std::make_unique<CurrentSchemasBindData>(std::move(schema));
}

// in_search_path
void InSearchPathFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto &search_path = ClientData::Get(context).catalog_search_path;
	BinaryExecutor::Execute<string_t, string_t, bool>(
	    input.data[0], input.data[1], result, [&](string_t db_name, string_t schema_name) {
		    return search_path->SchemaInSearchPath(context, Identifier(db_name.AsView()),
		                                           Identifier(schema_name.AsView()));
	    });
}

// txid_current
void TransactionIdCurrent(DataChunk &input, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto &catalog = Catalog::GetCatalog(context, DatabaseManager::GetDefaultDatabase(context));
	auto &transaction = Transaction::Get(context, catalog);
	auto val = Value::UBIGINT(transaction.GetSnapshotView().transaction_id - TRANSACTION_ID_START);
	result.Reference(val, count_t(input.size()));
}

// version
void VersionFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto &product_version = DBConfig::GetConfig(state.GetContext()).options.product_version;
	auto val = Value(product_version.empty() ? DuckDB::LibraryVersion() : product_version);
	result.Reference(val, count_t(input.size()));
}

} // namespace

ScalarFunction CurrentQueryFun::GetFunction() {
	ScalarFunction current_query({}, LogicalType::VARCHAR, CurrentQueryFunction);
	current_query.SetStability(FunctionStability::VOLATILE);
	return current_query;
}

ScalarFunction CurrentSchemaFun::GetFunction() {
	ScalarFunction current_schema({}, LogicalType::VARCHAR, CurrentSchemasFunction, CurrentSchemaBind);
	current_schema.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return current_schema;
}

ScalarFunction CurrentDatabaseFun::GetFunction() {
	ScalarFunction current_database({}, LogicalType::VARCHAR, CurrentDatabaseFunction);
	current_database.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return current_database;
}

ScalarFunction CurrentSchemasFun::GetFunction() {
	auto varchar_list_type = LogicalType::LIST(LogicalType::VARCHAR);
	ScalarFunction current_schemas({}, varchar_list_type, CurrentSchemasFunction, CurrentSchemasBind);
	current_schemas.GetSignature().AddParameter("include_implicit", LogicalType::BOOLEAN);
	current_schemas.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return current_schemas;
}

ScalarFunction InSearchPathFun::GetFunction() {
	ScalarFunction in_search_path({}, LogicalType::BOOLEAN, InSearchPathFunction);
	in_search_path.GetSignature()
	    .AddParameter("database_name", LogicalType::VARCHAR)
	    .AddParameter("schema_name", LogicalType::VARCHAR);
	in_search_path.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return in_search_path;
}

ScalarFunction CurrentTransactionIdFun::GetFunction() {
	ScalarFunction txid_current({}, LogicalType::UBIGINT, TransactionIdCurrent);
	txid_current.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return txid_current;
}

ScalarFunction VersionFun::GetFunction() {
	return ScalarFunction({}, LogicalType::VARCHAR, VersionFunction);
}

} // namespace duckdb
