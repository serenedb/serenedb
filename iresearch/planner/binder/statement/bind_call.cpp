#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"

namespace duckdb {

BoundStatement Binder::Bind(CallStatement &stmt) {
	SelectStatement select_statement;
	auto select_node = make_uniq<SelectNode>();
	auto table_function = make_uniq<TableFunctionRef>();
	table_function->function = std::move(stmt.function);
	select_node->select_list.push_back(make_uniq<StarExpression>());
	select_node->from_table = std::move(table_function);
	select_statement.node = std::move(select_node);

	// CALL is `SELECT * FROM func()` (which already propagates call_return_type) forced to materialize.
	allow_procedure_call = true;
	auto result = Bind(select_statement);
	GetStatementProperties().result_eagerness = ResultEagerness::FORCED;
	return result;
}

BoundStatement Binder::BindMaintenanceCall(const char *function_name,
                                           vector<unique_ptr<ParsedExpression>> arguments) {
	auto function = make_uniq<FunctionExpression>(function_name, std::move(arguments));
	function->BuiltinMutable() = true;
	CallStatement call;
	call.function = std::move(function);
	auto result = Bind(call);
	GetStatementProperties().return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
