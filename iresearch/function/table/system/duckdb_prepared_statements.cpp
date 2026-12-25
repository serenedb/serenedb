#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/prepared_statement_data.hpp"

namespace duckdb {
namespace {

struct ListedPreparedStatement {
	Identifier name;
	std::shared_ptr<PreparedStatementData> plan;
};

std::optional<std::vector<std::string>> ListPreparedParameters(const PreparedStatementData &plan) {
	if (plan.unbound_statement->named_param_map.empty()) {
		return std::nullopt;
	}
	return std::vector(plan.properties.parameter_count, LogicalType(LogicalTypeId::UNKNOWN).ToString());
}

std::optional<std::vector<std::string>> ListPreparedResults(const PreparedStatementData &plan) {
	std::vector<std::string> types;
	if (plan.properties.return_type == StatementReturnType::CHANGED_ROWS) {
		types.emplace_back("BIGINT");
	} else if (plan.properties.return_type == StatementReturnType::QUERY_RESULT && plan.physical_plan) {
		for (auto &type : plan.physical_plan->Root().GetTypes()) {
			types.push_back(type.ToString());
		}
	} else {
		return std::nullopt;
	}
	return types;
}

constexpr std::tuple PREPARED_STATEMENT_COLUMNS {
    Col {"name", &ListedPreparedStatement::name},
    Col {"statement", [](auto &row) { return row.plan->unbound_statement->ToString(); }},
    Col {"parameter_types", [](auto &row) { return ListPreparedParameters(*row.plan); }},
    Col {"result_types", [](auto &row) { return ListPreparedResults(*row.plan); }},
};

ListedRows<ListedPreparedStatement> ListPreparedStatements(ClientContext &context, TableFunctionInitInput &) {
	std::vector<ListedPreparedStatement> rows;
	for (auto &[name, statement] : context.client_data->prepared_statements) {
		rows.emplace_back(name, statement->plan);
	}
	return rows;
}

} // namespace

void DuckDBPreparedStatementsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<PREPARED_STATEMENT_COLUMNS, ListPreparedStatements>("sdb_prepared_statements"));
}

} // namespace duckdb
