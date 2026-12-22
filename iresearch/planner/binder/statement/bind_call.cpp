#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/star_expression.hpp"

namespace duckdb {

BoundStatement Binder::Bind(CallStatement &stmt) {
	SelectStatement select_statement;
	auto select_node = std::make_unique<SelectNode>();
	auto table_function = std::make_unique<TableFunctionRef>();
	table_function->query_location = stmt.function->GetQueryLocation();
	table_function->function = std::move(stmt.function);
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	select_node->from_table = std::move(table_function);
	select_statement.node = std::move(select_node);

	// CALL is `SELECT * FROM func()` (which already propagates call_return_type) forced to materialize.
	allow_procedure_call = true;
	auto result = Bind(select_statement);
	GetStatementProperties().result_eagerness = ResultEagerness::FORCED;
	return result;
}

} // namespace duckdb
