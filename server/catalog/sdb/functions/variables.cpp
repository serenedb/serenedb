#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/session/client_config.hpp"

namespace duckdb {
namespace {

struct ListedVariable {
	Identifier name;
	Value value;
};

constexpr std::tuple VARIABLE_COLUMNS {
    Col {"name", &ListedVariable::name},
    Col {"value", [](auto &row) { return row.value.ToString(); }},
    Col {"type", [](auto &row) { return row.value.type().ToString(); }},
};

ListedRows<ListedVariable> ListVariables(ClientContext &context, TableFunctionInitInput &) {
	auto &variables = ClientConfig::GetConfig(context).user_variables;
	std::vector<ListedVariable> rows;
	rows.reserve(variables.size());
	for (auto &[name, value] : variables) {
		rows.emplace_back(name, value);
	}
	return rows;
}

} // namespace

void DuckDBVariablesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<VARIABLE_COLUMNS, ListVariables>("sdb_variables"));
}

} // namespace duckdb
