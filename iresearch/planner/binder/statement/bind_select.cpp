#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"

namespace duckdb {

void Binder::DropRowMarker(BoundStatement &statement) {
	if (!statement.types.empty()) {
		return;
	}
	if (statement.plan->type != LogicalOperatorType::LOGICAL_PROJECTION) {
		auto projection =
		    std::make_unique<LogicalProjection>(GenerateTableIndex(), std::vector<std::unique_ptr<Expression>>());
		projection->AddChild(std::move(statement.plan));
		statement.plan = std::move(projection);
	}
	statement.plan->expressions.clear();
}

BoundStatement Binder::Bind(SelectStatement &stmt) {
	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::AUTO;
	properties.return_type = StatementReturnType::QUERY_RESULT;
	auto result = Bind(*stmt.node);
	// A bare table-function passthrough honors the function's call_return_type (e.g. a CONNECT-routed
	// DDL/SET reports as NOTHING), but only when the function opts in via a non-default modifier.
	if (result.plan) {
		auto get = GetPassthroughTableFunctionGet(*result.plan);
		if (get && get->function.call_return_type != StatementReturnType::QUERY_RESULT) {
			properties.return_type = get->function.call_return_type;
		}
		DropRowMarker(result);
	}
	return result;
}

} // namespace duckdb
