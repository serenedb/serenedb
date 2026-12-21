#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/statement/logical_plan_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include <absl/strings/str_cat.h>
#include <algorithm>

namespace duckdb {

TableIndex GetMaxTableIndex(LogicalOperator &op) {
	StackDepth::Check();
	TableIndex result(0);
	for (auto &child : op.children) {
		auto max_child_index = GetMaxTableIndex(*child);
		result = MaxValue<TableIndex>(result, max_child_index);
	}
	auto indexes = op.GetTableIndex();
	for (auto &index : indexes) {
		result = MaxValue<TableIndex>(result, index);
	}
	return result;
}

BoundStatement Binder::Bind(LogicalPlanStatement &stmt) {
	BoundStatement result;
	result.types = stmt.plan->types;
	result.names.reserve(result.types.size());
	for (idx_t i = 0; i < result.types.size(); i++) {
		result.names.emplace_back(absl::StrCat("col", i));
	}
	result.plan = std::move(stmt.plan);

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::AUTO;
	properties.return_type = StatementReturnType::QUERY_RESULT; // TODO could also be something else

	if (parent) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("LogicalPlanStatement should be bound in root binder"));
	}
	global_binder_state->bound_tables = GetMaxTableIndex(*result.plan).index + 1;
	return result;
}

} // namespace duckdb
