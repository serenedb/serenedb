#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_join.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/scalar/compressed_materialization_utils.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"

namespace duckdb {

static optional_idx DecompressedColumn(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return optional_idx();
	}
	const auto &type = expr.GetReturnType();
	if (!TypeIsIntegral(type.InternalType()) && type.id() != LogicalTypeId::VARCHAR) {
		return optional_idx();
	}
	const auto kind = CMUtils::GetExpressionType(expr.Cast<BoundFunctionExpression>());
	if (kind != CMExpressionType::CAST && kind != CMExpressionType::DECOMPRESS) {
		return optional_idx();
	}
	const auto input = CMUtils::GetWrappedInput(expr);
	if (!input || input->GetExpressionType() != ExpressionType::BOUND_REF) {
		return optional_idx();
	}
	return input->Cast<BoundReferenceExpression>().Index();
}

static void TrySetGroupRank(PhysicalOperator &plan, const vector<BoundOrderByNode> &orders, idx_t limit, idx_t offset,
                            const shared_ptr<DynamicFilterData> &filter) {
	idx_t total;
	if (!TryAddOperator::Operation(limit, offset, total) || total == 0) {
		return;
	}
	optional_ptr<PhysicalProjection> projection;
	auto aggregate = PhysicalHashAggregate::GetLimitable(plan, projection);
	if (!aggregate) {
		return;
	}
	auto &data = aggregate->grouped_aggregate_data;
	if (data.group_limit.limit.IsValid() || aggregate->grouping_sets[0].size() != data.groups.size()) {
		return;
	}
	GroupLimit group_limit;
	bool leading_decompressed = false;
	for (auto &node : orders) {
		if (node.expression->GetExpressionType() != ExpressionType::BOUND_REF) {
			return;
		}
		auto column = node.expression->Cast<BoundReferenceExpression>().Index();
		bool decompressed = false;
		if (projection) {
			auto &expr = *projection->select_list[column];
			if (expr.GetExpressionType() == ExpressionType::BOUND_REF) {
				column = expr.Cast<BoundReferenceExpression>().Index();
			} else {
				const auto source = DecompressedColumn(expr);
				if (!source.IsValid()) {
					return;
				}
				column = source.GetIndex();
				decompressed = true;
			}
		}
		if (decompressed ? column >= data.groups.size() : column >= data.groups.size() + data.aggregates.size()) {
			return;
		}
		if (group_limit.columns.empty()) {
			leading_decompressed = decompressed;
		}
		if (std::find(group_limit.columns.begin(), group_limit.columns.end(), column) == group_limit.columns.end()) {
			group_limit.columns.push_back(column);
			group_limit.order.emplace_back(node.type, node.null_order);
		}
	}
	if (!group_limit.RanksByAggregate(data.groups.size())) {
		return;
	}
	group_limit.limit = total;
	if (group_limit.columns[0] < data.groups.size() && !leading_decompressed) {
		group_limit.filter = filter;
	}
	data.group_limit = std::move(group_limit);
}

static vector<idx_t> RebaseColumns(const vector<ProjectionIndex> &columns, LogicalOperator &from,
                                   const LogicalOperator &to) {
	vector<idx_t> result;
	if (columns.empty()) {
		for (idx_t i = 0; i < from.types.size(); i++) {
			result.push_back(i);
		}
	} else {
		for (auto &idx : columns) {
			result.push_back(idx.GetIndex());
		}
	}
	for (reference<LogicalOperator> node = from; &node.get() != &to; node = *node.get().children[0]) {
		auto &expressions = node.get().expressions;
		for (auto &i : result) {
			i = expressions[i]->Cast<BoundReferenceExpression>().Index();
		}
	}
	return result;
}

optional_ptr<PhysicalOperator> PhysicalPlanGenerator::TryConsumeTopN(LogicalOperator &child, idx_t order_count,
                                                                     const vector<ProjectionIndex> &projection_map,
                                                                     const BoundLimitNode &limit,
                                                                     const BoundLimitNode &offset) {
	auto consumer = LogicalGet::TopNConsumer(child, order_count, limit, offset);
	if (!consumer || !consumer->function.consume_top_n(context, *consumer->bind_data, limit, offset)) {
		return nullptr;
	}
	auto &get = *consumer;
	auto columns = RebaseColumns(projection_map, child, get);
	vector<ProjectionIndex> narrowed;
	narrowed.reserve(columns.size());
	for (auto column : columns) {
		narrowed.push_back(get.projection_ids.empty() ? ProjectionIndex(column) : get.projection_ids[column]);
	}
	get.projection_ids = std::move(narrowed);
	get.ResolveOperatorTypes();
	return &CreatePlan(get);
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalTopN &op) {
	D_ASSERT(op.children.size() == 1);
	if (auto consumed = TryConsumeTopN(*op.children[0], op.orders.size(), op.projection_map,
	                                   BoundLimitNode::ConstantValue(NumericCast<int64_t>(op.limit)),
	                                   BoundLimitNode::ConstantValue(NumericCast<int64_t>(op.offset)))) {
		return *consumed;
	}
	auto &plan = CreatePlan(*op.children[0]);
	TrySetGroupRank(plan, op.orders, NumericCast<idx_t>(op.limit), NumericCast<idx_t>(op.offset), op.dynamic_filter);
	auto projections = PhysicalJoin::FillProjectionMap(plan, op.projection_map);
	auto &top_n =
	    Make<PhysicalTopN>(op.types, std::move(op.orders), NumericCast<idx_t>(op.limit), NumericCast<idx_t>(op.offset),
	                       std::move(op.dynamic_filter), op.estimated_cardinality, std::move(projections));
	top_n.children.push_back(plan);
	return top_n;
}

} // namespace duckdb
