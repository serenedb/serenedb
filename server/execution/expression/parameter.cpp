#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(const BoundParameterExpression &expr,
                                                                ExpressionExecutorState &root) {
	auto result = std::make_unique<ExpressionState>(expr, root);
	result->Finalize();
	return result;
}

void ExpressionExecutor::Execute(const BoundParameterExpression &expr, ExpressionState *state,
                                 const SelectionVector *sel, idx_t count, Vector &result) {
	D_ASSERT(expr.ParameterData());
	D_ASSERT(expr.ParameterData()->return_type == expr.GetReturnType());
	D_ASSERT(expr.ParameterData()->GetValue().type() == expr.GetReturnType());
	result.Reference(expr.ParameterData()->GetValue(), count_t(count));
}

} // namespace duckdb
