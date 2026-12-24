#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/optimizer/compressed_materialization.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"

namespace duckdb {

static optional_ptr<const BoundColumnRefExpression> CarriedColumn(const BoundAggregateExpression &aggregate) {
	if (aggregate.Function().GetName() != FirstFun::Name ||
	    aggregate.GetAggregateType() != AggregateType::NON_DISTINCT ||
	    aggregate.StateExportMode() != AggregateStateExportMode::NONE || aggregate.GetOrderBys() ||
	    aggregate.GetChildren()[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	return aggregate.GetChildren()[0]->Cast<BoundColumnRefExpression>();
}

void CompressedMaterialization::CompressAggregate(std::unique_ptr<LogicalOperator> &op) {
	auto &aggregate = op->Cast<LogicalAggregate>();
	const auto filtered_group = aggregate.group_limit.FilterColumn();
	auto &groups = aggregate.groups;
	column_binding_map_t<idx_t> colref_groups;
	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		if (groups[group_idx]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		    !colref_groups.emplace(groups[group_idx]->Cast<BoundColumnRefExpression>().Binding(), group_idx).second) {
			return; // Duplicate group - don't compress
		}
	}
	auto &group_stats = aggregate.group_stats;

	// No need to compress if there are no groups/stats
	if (groups.empty() || group_stats.empty()) {
		return;
	}
	D_ASSERT(groups.size() == group_stats.size());

	const auto bindings_out = aggregate.GetColumnBindings();
	auto keep = [&](idx_t group_idx) {
		return bucketed_groups.contains(bindings_out[group_idx]) ||
		       (filtered_group.IsValid() && filtered_group.GetIndex() == group_idx);
	};
	column_binding_set_t referenced_bindings;
	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		const auto &group_expr = *groups[group_idx];
		if (group_expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF || keep(group_idx)) {
			GetReferencedBindings(group_expr, referenced_bindings);
		}
	}

	// Anything referenced in the aggregate functions is also excluded, except the columns that first() only carries
	column_binding_map_t<idx_t> carried;
	for (idx_t expr_idx = 0; expr_idx < aggregate.expressions.size(); expr_idx++) {
		const auto &expr = *aggregate.expressions[expr_idx];
		D_ASSERT(expr.GetExpressionType() == ExpressionType::BOUND_AGGREGATE);
		const auto &aggr_expr = expr.Cast<BoundAggregateExpression>();
		const auto column = CarriedColumn(aggr_expr);
		if (!column || colref_groups.contains(column->Binding()) ||
		    !carried.emplace(column->Binding(), expr_idx).second) {
			for (const auto &child : aggr_expr.GetChildren()) {
				GetReferencedBindings(*child, referenced_bindings);
			}
		}
		if (aggr_expr.GetFilter()) {
			GetReferencedBindings(*aggr_expr.GetFilter(), referenced_bindings);
		}
		if (aggr_expr.GetOrderBys()) {
			const auto exported = aggr_expr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT;
			for (const auto &order : aggr_expr.GetOrderBys()->orders) {
				const auto &order_expr = *order.expression;
				if (exported || order_expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
					GetReferencedBindings(order_expr, referenced_bindings);
				}
			}
		}
	}

	absl::erase_if(carried, [&](const auto &column) { return referenced_bindings.contains(column.first); });
	for (auto &column : carried) {
		referenced_bindings.insert(column.first);
	}

	CompressedMaterializationInfo info(*op, {}, {});
	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		auto &group_expr = groups[group_idx];
		if (keep(group_idx) || (group_expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		                        referenced_bindings.contains(group_expr->Cast<BoundColumnRefExpression>().Binding()))) {
			continue;
		}
		optional_ptr<BaseStatistics> stats = GetVariantWrapperStats(*group_expr);
		auto compress_expr = stats ? GetCompressExpression(group_expr->Copy(), *stats) : nullptr;
		if (!compress_expr) {
			stats = group_stats[group_idx].get();
			compress_expr = stats ? GetCompressExpression(group_expr->Copy(), *stats) : nullptr;
		}
		if (!compress_expr) {
			continue;
		}
		CMBindingInfo binding_info(bindings_out[group_idx], group_expr->GetReturnType());
		binding_info.materialization_type = compress_expr->materialization_type;
		binding_info.stats = stats->ToUnique();
		info.binding_map.emplace(bindings_out[group_idx], std::move(binding_info));
		if (group_expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    !CompressIntoChildProjection(*op, group_expr->Cast<BoundColumnRefExpression>().Binding(), *compress_expr)) {
			group_expr = std::move(compress_expr->expression);
		}
		group_stats[group_idx] = std::move(compress_expr->stats);
		statistics_map[bindings_out[group_idx]] = group_stats[group_idx]->ToUnique();
	}
	for (auto &expression : aggregate.expressions) {
		auto &order_bys = expression->Cast<BoundAggregateExpression>().GetOrderBysMutable();
		if (!order_bys) {
			continue;
		}
		for (auto &order : order_bys->orders) {
			auto &key = order.expression;
			if (key->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				continue;
			}
			const auto binding = key->Cast<BoundColumnRefExpression>().Binding();
			const auto group = colref_groups.find(binding);
			if (group != colref_groups.end()) {
				key = groups[group->second]->Copy();
				continue;
			}
			const auto stats = statistics_map.find(binding);
			auto compress_expr = stats == statistics_map.end() || referenced_bindings.contains(binding)
			                         ? nullptr
			                         : GetCompressExpression(key->Copy(), *stats->second);
			if (!compress_expr) {
				continue;
			}
			if (CompressIntoChildProjection(aggregate, binding, *compress_expr)) {
				referenced_bindings.insert(binding);
			} else {
				key = std::move(compress_expr->expression);
			}
		}
	}
	for (auto &[binding, expr_idx] : carried) {
		auto &expression = aggregate.expressions[expr_idx];
		auto &children = expression->Cast<BoundAggregateExpression>().GetChildrenMutable();
		const auto stats = statistics_map.find(binding);
		auto compress_expr = stats == statistics_map.end() || !stats->second
		                         ? nullptr
		                         : GetCompressExpression(children[0]->Copy(), *stats->second);
		if (!compress_expr) {
			continue;
		}
		const auto output = bindings_out[groups.size() + expr_idx];
		const auto result_stats = statistics_map.find(output);
		const bool can_be_null =
		    result_stats == statistics_map.end() || !result_stats->second || result_stats->second->CanHaveNull();
		CMBindingInfo binding_info(output, children[0]->GetReturnType());
		binding_info.materialization_type = compress_expr->materialization_type;
		binding_info.stats = stats->second->ToUnique();
		if (can_be_null) {
			binding_info.stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
		}
		info.binding_map.emplace(output, std::move(binding_info));
		if (!CompressIntoChildProjection(*op, binding, *compress_expr)) {
			children[0] = std::move(compress_expr->expression);
		}
		auto alias = expression->GetAlias();
		auto &filter = expression->Cast<BoundAggregateExpression>().GetFilterMutable();
		const auto function = GetBuiltinAggregateFunction(context, FirstFun::Name, {children[0]->GetReturnType()});
		expression = FunctionBinder(context).BindAggregateFunction(function, std::move(children), std::move(filter));
		expression->SetAlias(std::move(alias));
		if (can_be_null) {
			compress_expr->stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
		}
		statistics_map[output] = std::move(compress_expr->stats);
	}
	if (!info.binding_map.empty()) {
		CreateDecompressProjection(op, info);
	}
}

} // namespace duckdb
