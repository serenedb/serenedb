#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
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
#include <utility>

namespace duckdb {

namespace {

// current_query
void CurrentQueryFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	Value val(state.GetContext().GetCurrentQuery());
	result.Reference(val, count_t(input.size()));
}

template <typename Visit, typename VisitTemporary>
bool VisitUsableSearchPath(ClientContext &context, const CatalogSearchPath &search_path, const RoleAccess &role,
                           Visit &&visit, VisitTemporary &&visit_temporary) {
	auto current_catalog = DatabaseManager::GetDefaultDatabase(context);
	bool searched_current_catalog = false;
	for (auto &entry : search_path.GetResolvedSetPaths()) {
		if (search_path.NamesTemporary(entry)) {
			visit_temporary();
		}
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

struct CurrentSchemaBindData : public FunctionData {
	explicit CurrentSchemaBindData(Value result_value) : result(std::move(result_value)) {
	}

	Value result;

public:
	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<CurrentSchemaBindData>(result);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<CurrentSchemaBindData>();
		return Value::NotDistinctFrom(result, other.result);
	}
};

struct SchemaListsBindData : public FunctionData {
	static constexpr idx_t NULL_LIST = 2;

	SchemaListsBindData(Value without_implicit_p, Value with_implicit_p)
	    : without_implicit(std::move(without_implicit_p)), with_implicit(std::move(with_implicit_p)),
	      lists(with_implicit.type(), 3) {
		lists.SetValue(0, without_implicit);
		lists.SetValue(1, with_implicit);
		lists.SetValue(NULL_LIST, Value(with_implicit.type()));
		FlatVector::SetSize(lists, count_t(3));
	}

	Value without_implicit;
	Value with_implicit;
	Vector lists;

	std::unique_ptr<FunctionData> Copy() const final {
		return std::make_unique<SchemaListsBindData>(without_implicit, with_implicit);
	}
	bool Equals(const FunctionData &other_p) const final {
		auto &other = other_p.Cast<SchemaListsBindData>();
		return Value::NotDistinctFrom(without_implicit, other.without_implicit) &&
		       Value::NotDistinctFrom(with_implicit, other.with_implicit);
	}
};

std::unique_ptr<FunctionData> CurrentSchemasBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &search_path =
	    SearchPathOf(context, input.HasBinder() ? input.GetBinder().EntryRetriever().FunctionSearchPath() : nullptr);
	std::vector<Value> with_implicit;
	bool list_temporary = false;
	// PG-compliant implicit prefix: pg_temp (if the session has any temp
	// objects), then pg_catalog. Then user-set schemas in the current DB.
	auto temp_db = DatabaseManager::Get(context).GetDatabase(context, TEMP_CATALOG);
	if (temp_db) {
		// Sentinel exception to abort Scan on the first hit. SchemaCatalogEntry::Scan
		// has no early-exit callback, so throw/catch is the cheapest way to bail out.
		struct FoundTempObject : std::exception {};
		try {
			for (auto &schema_ref : temp_db->GetCatalog().GetSchemas(context)) {
				schema_ref.get().Scan(context, CatalogType::TABLE_ENTRY, [](CatalogEntry &entry) {
					if (!entry.internal) {
						throw FoundTempObject {};
					}
				});
			}
		} catch (FoundTempObject &) {
			list_temporary = true;
		}
	}
	const auto visit_temporary = [&] {
		if (std::exchange(list_temporary, false)) {
			with_implicit.emplace_back("pg_temp");
		}
	};
	if (absl::c_none_of(search_path.GetSetPaths(),
	                    [&](const CatalogSearchEntry &entry) { return search_path.NamesTemporary(entry); })) {
		visit_temporary();
	}
	if (absl::c_none_of(search_path.GetSetPaths(),
	                    [](const CatalogSearchEntry &entry) { return entry.GetSchema() == "pg_catalog"; })) {
		with_implicit.emplace_back("pg_catalog");
	}
	std::vector<Value> without_implicit;
	VisitUsableSearchPath(
	    context, search_path, input.Role(),
	    [&](const Identifier &schema) {
		    without_implicit.emplace_back(schema);
		    with_implicit.emplace_back(schema);
		    return true;
	    },
	    visit_temporary);
	return std::make_unique<SchemaListsBindData>(Value::LIST(LogicalType::VARCHAR, std::move(without_implicit)),
	                                             Value::LIST(LogicalType::VARCHAR, std::move(with_implicit)));
}

// current_schemas
void CurrentSchemasFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto &lists = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<SchemaListsBindData>().lists;
	const VectorIterator<bool> include_implicit(input.data[0]);
	const auto list_of = [&](idx_t row) -> idx_t {
		const auto include = include_implicit[row];
		return include.IsValid() ? include.GetValue() : SchemaListsBindData::NULL_LIST;
	};
	const idx_t count = input.size();
	if (input.AllConstant()) {
		ConstantVector::Reference(result, count_t(count), lists, list_of(0), 3);
		return;
	}
	SelectionVector sel(count);
	for (idx_t row = 0; row < count; row++) {
		sel.set_index(row, list_of(row));
	}
	result.Slice(lists, sel, count);
}

// current_schema
void CurrentSchemaFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CurrentSchemaBindData>();
	result.Reference(info.result, count_t(input.size()));
}

std::unique_ptr<FunctionData> CurrentSchemaBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &search_path =
	    SearchPathOf(context, input.HasBinder() ? input.GetBinder().EntryRetriever().FunctionSearchPath() : nullptr);
	Value schema(LogicalType::VARCHAR);
	const bool searched_current_catalog =
	    VisitUsableSearchPath(
	        context, search_path, input.Role(),
	        [&](const Identifier &name) {
		        schema = Value(name);
		        return false;
	        },
	        [] {});
	if (schema.IsNull() && !searched_current_catalog && !search_path.GetSetPaths().empty()) {
		auto current_catalog = DatabaseManager::GetDefaultDatabase(context);
		auto default_schema = search_path.GetDefaultSchema(context, current_catalog);
		if (default_schema &&
		    Catalog::GetSchema(NoCheck, context, current_catalog, *default_schema, OnEntryNotFound::RETURN_NULL)) {
			schema = Value(*default_schema);
		}
	}
	return std::make_unique<CurrentSchemaBindData>(std::move(schema));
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

} // namespace

ScalarFunction CurrentQueryFun::GetFunction() {
	ScalarFunction current_query({}, LogicalType::VARCHAR, CurrentQueryFunction);
	current_query.SetStability(FunctionStability::VOLATILE);
	return current_query;
}

ScalarFunction CurrentSchemaFun::GetFunction() {
	ScalarFunction current_schema({}, LogicalType::VARCHAR, CurrentSchemaFunction, CurrentSchemaBind);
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

} // namespace duckdb
