#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_join.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"

namespace duckdb {

static bool TryFuseGroupTopN(PhysicalHashAggregate &aggregate, const LogicalTopN &op) {
	auto &data = aggregate.grouped_aggregate_data;
	auto &group_limit = data.group_limit;
	if (!group_limit.limit.IsValid() || group_limit.columns.size() != data.groups.size()) {
		return false;
	}
	D_ASSERT(group_limit.limit.GetIndex() == op.limit + op.offset);
	return aggregate.TryFuseTopN(op.offset);
}

static void TrySetGroupRank(PhysicalHashAggregate &aggregate, PhysicalOperator &plan, const LogicalTopN &op) {
	idx_t total;
	if (!TryAddOperator::Operation(op.limit, op.offset, total) || total == 0) {
		return;
	}
	auto &data = aggregate.grouped_aggregate_data;
	if (data.group_limit.limit.IsValid()) {
		return;
	}
	GroupLimit group_limit;
	bool leading_decompressed = false;
	for (auto &node : op.orders) {
		if (node.expression->GetExpressionType() != ExpressionType::BOUND_REF) {
			return;
		}
		bool decompressed;
		const auto column = PhysicalHashAggregate::AggregateColumn(
		    plan, node.expression->Cast<BoundReferenceExpression>().Index(), decompressed);
		const auto columns = decompressed ? data.groups.size() : data.groups.size() + data.aggregates.size();
		if (!column.IsValid() || column.GetIndex() >= columns) {
			return;
		}
		if (group_limit.columns.empty()) {
			leading_decompressed = decompressed;
		}
		group_limit.AddColumn(column.GetIndex(), node.type, node.null_order);
	}
	if (!group_limit.RanksByAggregate(data.groups.size())) {
		return;
	}
	group_limit.limit = total;
	if (group_limit.columns[0] < data.groups.size() && !leading_decompressed) {
		group_limit.filter = op.dynamic_filter;
	}
	data.group_limit = std::move(group_limit);
}

static std::vector<idx_t> RebaseColumns(const std::vector<ProjectionIndex> &columns, LogicalOperator &from,
                                   const LogicalOperator &to) {
	std::vector<idx_t> result;
	if (columns.empty()) {
		for (idx_t i = 0; i < from.types.size(); i++) {
			result.push_back(i);
		}
	} else {
		for (auto &idx : columns) {
			result.push_back(idx.GetIndex());
		}
	}
	for (std::reference_wrapper<LogicalOperator> node = from; &node.get() != &to; node = *node.get().children[0]) {
		auto &expressions = node.get().expressions;
		for (auto &i : result) {
			i = expressions[i]->Cast<BoundReferenceExpression>().Index();
		}
	}
	return result;
}

optional_ptr<PhysicalOperator> PhysicalPlanGenerator::TryConsumeTopN(LogicalOperator &child, idx_t order_count,
                                                                     const std::vector<ProjectionIndex> &projection_map,
                                                                     const BoundLimitNode &limit,
                                                                     const BoundLimitNode &offset) {
	auto consumer = LogicalGet::TopNConsumer(child, order_count, limit, offset);
	if (!consumer || !consumer->function.consume_top_n(context, *consumer->bind_data, limit, offset)) {
		return nullptr;
	}
	auto &get = *consumer;
	auto columns = RebaseColumns(projection_map, child, get);
	std::vector<ProjectionIndex> narrowed;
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
	auto projections = PhysicalJoin::FillProjectionMap(plan, op.projection_map);
	if (auto aggregate = PhysicalHashAggregate::GetLimitable(plan)) {
		if (TryFuseGroupTopN(*aggregate, op)) {
			if (op.projection_map.empty()) {
				return plan;
			}
			std::vector<std::unique_ptr<Expression>> select_list;
			for (auto column : projections) {
				select_list.push_back(std::make_unique<BoundReferenceExpression>(plan.GetTypes()[column], column));
			}
			auto &projection = Make<PhysicalProjection>(op.types, std::move(select_list), op.estimated_cardinality);
			projection.children.push_back(plan);
			return projection;
		}
		TrySetGroupRank(*aggregate, plan, op);
	}
	auto &top_n =
	    Make<PhysicalTopN>(op.types, std::move(op.orders), NumericCast<idx_t>(op.limit), NumericCast<idx_t>(op.offset),
	                       std::move(op.dynamic_filter), op.estimated_cardinality, std::move(projections));
	top_n.children.push_back(plan);
	return top_n;
}

} // namespace duckdb
