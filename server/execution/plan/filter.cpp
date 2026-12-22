#include "server/execution/aggregate/group_pruning.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/filter/filter.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/plan_generator.hpp"
#include "server/optimizer/matcher/expression.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {

namespace {

void TrySetMinimum(PhysicalOperator &plan, const std::vector<std::unique_ptr<Expression>> &filters) {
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
		ExpressionType type;
		const auto constant = ExpressionFilter::TryGetColumnConstantComparison(comparison, type);
		if (!constant || constant->GetValue().IsNull()) {
			continue;
		}
		const auto &value = constant->GetValue();
		const Expression &left = BoundComparisonExpression::Left(comparison);
		const Expression &column = &left == constant.get() ? BoundComparisonExpression::Right(comparison) : left;
		const auto source = PhysicalHashAggregate::AggregateColumn(plan, column.Cast<BoundReferenceExpression>().Index());
		if (!source.column.IsValid() || source.decompressed || source.column.GetIndex() < data.groups.size() ||
		    source.column.GetIndex() >= data.groups.size() + data.aggregates.size()) {
			continue;
		}
		const auto index = source.column.GetIndex() - data.groups.size();
		if (data.minimum_aggregate.IsValid() && data.minimum_aggregate.GetIndex() != index) {
			continue;
		}
		const auto &aggregate = data.aggregates[index]->Cast<BoundAggregateExpression>();
		const auto pruned = PrunedValue::Of(aggregate.Function(), aggregate.BindInfo().get());
		const auto minimum = pruned ? pruned->Minimum(type, value) : std::nullopt;
		if (!minimum || (pruned->Adds() && *minimum <= 0)) {
			continue;
		}
		if (!data.minimum_aggregate.IsValid() || *minimum > data.minimum) {
			data.minimum_aggregate = index;
			data.minimum = *minimum;
			data.minimum_comparison = type;
			data.minimum_value = value;
		}
	}
}

} // namespace

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalFilter &op) {
	D_ASSERT(op.children.size() == 1);
	std::reference_wrapper<PhysicalOperator> plan = CreatePlan(*op.children[0]);
	TrySetMinimum(plan, op.expressions);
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
