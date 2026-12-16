#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/filter/physical_filter.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"

namespace duckdb {

static void TrySetMinimumCount(PhysicalOperator &plan, const std::vector<std::unique_ptr<Expression>> &filters) {
	auto aggregate = PhysicalHashAggregate::GetLimitable(plan);
	if (!aggregate) {
		return;
	}
	auto &data = aggregate->grouped_aggregate_data;
	for (auto &filter : filters) {
		if (!BoundComparisonExpression::IsComparison(*filter)) {
			continue;
		}
		auto &comparison = filter->Cast<BoundFunctionExpression>();
		auto type = comparison.GetExpressionType();
		std::reference_wrapper<const Expression> column = BoundComparisonExpression::Left(comparison);
		std::reference_wrapper<const Expression> bound = BoundComparisonExpression::Right(comparison);
		if (column.get().GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
			std::swap(column, bound);
			type = FlipComparisonExpression(type);
		}
		if ((type != ExpressionType::COMPARE_GREATERTHAN && type != ExpressionType::COMPARE_GREATERTHANOREQUALTO) ||
		    column.get().GetExpressionType() != ExpressionType::BOUND_REF ||
		    bound.get().GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			continue;
		}
		const auto &value = bound.get().Cast<BoundConstantExpression>().GetValue();
		if (value.IsNull() || value.type().id() != LogicalTypeId::BIGINT) {
			continue;
		}
		bool decompressed;
		const auto output =
		    PhysicalHashAggregate::AggregateColumn(plan, column.get().Cast<BoundReferenceExpression>().Index(),
		                                           decompressed);
		if (!output.IsValid() || decompressed || output.GetIndex() < data.groups.size() ||
		    output.GetIndex() >= data.groups.size() + data.aggregates.size()) {
			continue;
		}
		const auto index = output.GetIndex() - data.groups.size();
		const auto &name = data.aggregates[index]->Cast<BoundAggregateExpression>().Function().GetName();
		const auto threshold = value.GetValue<int64_t>();
		if ((name != CountStarFun::Name && name != CountFun::Name) ||
		    (type == ExpressionType::COMPARE_GREATERTHAN && threshold == NumericLimits<int64_t>::Maximum())) {
			continue;
		}
		const auto minimum = type == ExpressionType::COMPARE_GREATERTHAN ? threshold + 1 : threshold;
		if (minimum > data.minimum_count) {
			data.minimum_count_aggregate = index;
			data.minimum_count = minimum;
		}
	}
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalFilter &op) {
	D_ASSERT(op.children.size() == 1);
	std::reference_wrapper<PhysicalOperator> plan = CreatePlan(*op.children[0]);
	TrySetMinimumCount(plan, op.expressions);
	if (!op.expressions.empty()) {
		// create a filter if there is anything to filter
		auto &filter = Make<PhysicalFilter>(plan.get().GetTypes(), std::move(op.expressions), op.estimated_cardinality);
		filter.children.push_back(plan);
		plan = filter;
	}
	if (op.HasProjectionMap()) {
		// there is a projection map, generate a physical projection
		std::vector<std::unique_ptr<Expression>> select_list;
		for (idx_t i = 0; i < op.projection_map.size(); i++) {
			select_list.push_back(std::make_unique<BoundReferenceExpression>(op.types[i], op.projection_map[i]));
		}
		auto &proj = Make<PhysicalProjection>(op.types, std::move(select_list), op.estimated_cardinality);
		proj.children.push_back(plan);
		plan = proj;
	}
	return plan;
}

} // namespace duckdb
