#include "iresearch/function/window/window_shared_expressions.hpp"
#include "iresearch/execution/expression_executor.hpp"

namespace duckdb {

column_t WindowSharedExpressions::RegisterExpr(const std::unique_ptr<Expression> &expr, Shared &shared) {
	auto pexpr = expr.get();
	if (!pexpr) {
		return DConstants::INVALID_INDEX;
	}

	//	We need to make separate columns for volatile arguments
	const auto is_volatile = expr->IsVolatile();
	auto &columns = shared.columns[ExpressionKey(*pexpr)];
	if (!columns.empty() && !is_volatile) {
		return columns.front();
	}

	// New column, find maximum column number
	column_t result = shared.size++;
	columns.emplace_back(result);

	return result;
}

std::vector<optional_ptr<const Expression>> WindowSharedExpressions::GetSortedExpressions(Shared &shared) {
	std::vector<optional_ptr<const Expression>> sorted(shared.size);
	for (auto &col : shared.columns) {
		auto &expr = col.first.Get();
		for (auto col_idx : col.second) {
			sorted[col_idx] = &expr;
		}
	}

	return sorted;
}
void WindowSharedExpressions::PrepareExecutors(Shared &shared, ExpressionExecutor &exec, DataChunk &chunk) {
	const auto sorted = GetSortedExpressions(shared);
	std::vector<LogicalType> types;
	for (auto expr : sorted) {
		exec.AddExpression(*expr);
		types.emplace_back(expr->GetReturnType());
	}

	if (!types.empty()) {
		chunk.Initialize(exec.GetAllocator(), types);
	}
}

} // namespace duckdb
