#include "server/optimizer/statistics_propagator.hpp"

#include <absl/time/clock.h>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/session/client_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/optimizer/compressed_materialization.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/list.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/copy_to_file.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/positional_join.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/window.hpp"
#include "server/planner/operator/limit.hpp"

namespace duckdb {

StatisticsPropagator::StatisticsPropagator(Optimizer &optimizer_p, std::unique_ptr<LogicalOperator> &root_p,
                                           StatisticsPropagationMode mode_p)
    : optimizer(optimizer_p), context(optimizer.context), mode(mode_p), root(root_p) {
	root->ResolveOperatorTypes();
}

void StatisticsPropagator::ReplaceWithEmptyResult(std::unique_ptr<LogicalOperator> &node) {
	node = std::make_unique<LogicalEmptyResult>(std::move(node));
	node->ResolveOperatorTypes();
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateChildren(LogicalOperator &node,
                                                                   std::unique_ptr<LogicalOperator> &node_ptr) {
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx++) {
		PropagateStatistics(node.children[child_idx]);
	}
	return nullptr;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(LogicalOperator &node,
                                                                     std::unique_ptr<LogicalOperator> &node_ptr) {
	std::unique_ptr<NodeStatistics> result;
	switch (node.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		result = PropagateStatistics(node.Cast<LogicalAggregate>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
		result = PropagateStatistics(node.Cast<LogicalCopyToFile>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		result = PropagateStatistics(node.Cast<LogicalCrossProduct>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_CTE_REF:
		result = PropagateStatistics(node.Cast<LogicalCTERef>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		result = PropagateStatistics(node.Cast<LogicalMaterializedCTE>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_FILTER:
		result = PropagateStatistics(node.Cast<LogicalFilter>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_GET:
		result = PropagateStatistics(node.Cast<LogicalGet>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		result = PropagateStatistics(node.Cast<LogicalProjection>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
		result = PropagateStatistics(node.Cast<LogicalSecureView>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		result = PropagateStatistics(node.Cast<LogicalJoin>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_LIMIT:
		result = PropagateStatistics(node.Cast<LogicalLimit>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		result = PropagateStatistics(node.Cast<LogicalPositionalJoin>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		result = PropagateStatistics(node.Cast<LogicalSetOperation>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		result = PropagateStatistics(node.Cast<LogicalOrder>(), node_ptr);
		break;
	case LogicalOperatorType::LOGICAL_WINDOW:
		result = PropagateStatistics(node.Cast<LogicalWindow>(), node_ptr);
		break;
	default:
		result = PropagateChildren(node, node_ptr);
	}

	if (mode == StatisticsPropagationMode::FULL && uncompressed.get() != &node &&
	    !optimizer.OptimizerDisabled(OptimizerType::COMPRESSED_MATERIALIZATION)) {
		// compress data based on statistics for materializing operators
		CompressedMaterialization compressed_materialization(optimizer, *root, statistics_map, types_resolved,
		                                                     removed_expressions, path);
		compressed_materialization.Compress(node_ptr);
	}

	return result;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(std::unique_ptr<LogicalOperator> &node_ptr) {
	StackDepth::Check();
	path.push_back(node_ptr);
	auto result = PropagateStatistics(*node_ptr, node_ptr);
	path.pop_back();
	SDB_IF_FAILURE("slow_statistics_propagation") {
		absl::SleepFor(absl::Milliseconds(10));
	}
	context.InterruptCheck();
	return result;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(LogicalCopyToFile &op,
                                                                     std::unique_ptr<LogicalOperator> &node_ptr) {
	auto stats = PropagateChildren(op, node_ptr);
	if (!op.function.copy_to_propagate_statistics || !op.bind_data || op.children.empty()) {
		return stats;
	}
	auto bindings = op.children[0]->GetColumnBindings();
	std::vector<optional_ptr<BaseStatistics>> column_stats(bindings.size());
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto entry = statistics_map.find(bindings[i]);
		if (entry != statistics_map.end()) {
			column_stats[i] = entry->second.get();
		}
	}
	CopyToPropagateStatsInput input {context, *op.bind_data, column_stats};
	op.function.copy_to_propagate_statistics(input);
	return stats;
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(Expression &expr,
                                                                     std::unique_ptr<Expression> &expr_ptr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_AGGREGATE:
		return PropagateExpression(expr.Cast<BoundAggregateExpression>(), expr_ptr);
	case ExpressionClass::BOUND_CASE:
		return PropagateExpression(expr.Cast<BoundCaseExpression>(), expr_ptr);
	case ExpressionClass::BOUND_CONJUNCTION:
		return PropagateExpression(expr.Cast<BoundConjunctionExpression>(), expr_ptr);
	case ExpressionClass::BOUND_FUNCTION:
		return PropagateExpression(expr.Cast<BoundFunctionExpression>(), expr_ptr);
	case ExpressionClass::BOUND_CONSTANT:
		return PropagateExpression(expr.Cast<BoundConstantExpression>(), expr_ptr);
	case ExpressionClass::BOUND_COLUMN_REF:
		return PropagateExpression(expr.Cast<BoundColumnRefExpression>(), expr_ptr);
	case ExpressionClass::BOUND_OPERATOR:
		return PropagateExpression(expr.Cast<BoundOperatorExpression>(), expr_ptr);
	case ExpressionClass::BOUND_REF:
		if (lambda_columns) {
			auto index = expr.Cast<BoundReferenceExpression>().Index();
			D_ASSERT(index < lambda_columns->size());
			return (*lambda_columns)[index].ToUnique();
		}
		break;
	default:
		break;
	}
	ExpressionIterator::EnumerateChildren(expr, [&](std::unique_ptr<Expression> &child) { PropagateExpression(child); });
	return nullptr;
}

std::unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(std::unique_ptr<Expression> &expr) {
#ifdef D_ASSERT_IS_ENABLED
	auto return_type = expr->GetReturnType();
#endif
	auto stats = PropagateExpression(*expr, expr);
	D_ASSERT(expr->GetReturnType() != return_type || expr->GetReturnType().EqualsIncludingCollation(return_type));
	if (!stats || expr->IsVolatile()) {
		return nullptr;
	}
	if (Settings::Get<DebugVerifyStatsSetting>(context)) {
		expr->SetVerificationStats(stats->ToUnique());
	}
	return stats;
}

} // namespace duckdb
