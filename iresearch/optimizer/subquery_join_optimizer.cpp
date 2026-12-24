////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/subquery_join_optimizer.hpp"

#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/aggregate_rewrite_helper.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/optimizer/relation_statistics/relation_statistics_extractor.hpp"
#include "iresearch/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/logical_operator_repeatability.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/unique_keys.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

namespace {

constexpr idx_t MIN_ROWS_PER_KEY = 8;
constexpr idx_t MIN_INNER_ROWS_PER_OUTER_ROW = 4;
constexpr idx_t MIN_RESTRICTED_ROWS = 100000;

std::optional<DistinctCount> MaxDistinctCount(const Expression &expr, const RelationStats &stats) {
	std::optional<ColumnBinding> column;
	bool several_columns = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &colref) {
		several_columns |= column && *column != colref.Binding();
		column = colref.Binding();
	});
	auto column_stats = column && !several_columns ? stats.GetColumnStats(*column) : nullptr;
	return column_stats ? std::optional(column_stats->distinct_count) : std::nullopt;
}

std::unique_ptr<LogicalAggregate> GroupByJoinKeys(Binder &binder, LogicalComparisonJoin &join) {
	auto result = std::make_unique<LogicalAggregate>(binder.GenerateTableIndex(), binder.GenerateTableIndex(),
	                                                 std::vector<std::unique_ptr<Expression>>());
	GroupingSet keys;
	for (auto &condition : join.conditions) {
		if (!condition.IsEquality()) {
			continue;
		}
		auto &key = condition.RightReference();
		const ProjectionIndex group_idx(result->groups.size());
		auto group = std::make_unique<BoundColumnRefExpression>(key->GetReturnType(),
		                                                        ColumnBinding(result->group_index, group_idx));
		result->groups.push_back(std::exchange(key, std::move(group)));
		keys.insert(group_idx);
	}
	result->grouping_sets.push_back(std::move(keys));
	return result;
}

std::unique_ptr<Expression> AddAggregate(ClientContext &context, LogicalAggregate &aggregate,
                                         const Identifier &function, std::unique_ptr<Expression> argument = nullptr) {
	std::vector<LogicalType> types;
	std::vector<std::unique_ptr<Expression>> arguments;
	if (argument) {
		types.push_back(argument->GetReturnType());
		arguments.push_back(std::move(argument));
	}
	const ColumnBinding binding(aggregate.aggregate_index, ProjectionIndex(aggregate.expressions.size()));
	aggregate.expressions.push_back(FunctionBinder(context).BindAggregateFunction(
	    GetBuiltinAggregateFunction(context, function, std::move(types)), std::move(arguments)));
	return std::make_unique<BoundColumnRefExpression>(aggregate.expressions.back()->GetReturnType(), binding);
}

std::unique_ptr<Expression> CompareWithBounds(ClientContext &context, LogicalAggregate &aggregate,
                                              const JoinCondition &condition) {
	const auto compare = [&](const Identifier &bound, ExpressionType comparison) {
		return BoundComparisonExpression::Create(comparison, condition.GetLHS().Copy(),
		                                         AddAggregate(context, aggregate, bound, condition.GetRHS().Copy()));
	};
	const auto comparison = condition.GetComparisonType();
	switch (comparison) {
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return compare(MaxFun::Name, comparison);
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return compare(MinFun::Name, comparison);
	default: {
		auto differs = std::make_unique<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
		for (auto &bound : {MinFun::Name, MaxFun::Name}) {
			differs->GetChildrenMutable().push_back(compare(bound, ExpressionType::COMPARE_NOTEQUAL));
		}
		return differs;
	}
	}
}

} // namespace

SubqueryJoinOptimizer::SubqueryJoinOptimizer(Optimizer &optimizer, std::unique_ptr<LogicalOperator> &root)
    : optimizer(optimizer), root(root) {
}

void SubqueryJoinOptimizer::Optimize() {
	VisitOperator(root);
}

bool SubqueryJoinOptimizer::BoundsDecideInequality(ClientContext &context, const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return StringType::GetCollation(type).empty() && Settings::Get<DefaultCollationSetting>(context).empty();
	case LogicalTypeId::BLOB:
		return true;
	default:
		return TypeIsConstantSize(type.InternalType());
	}
}

void SubqueryJoinOptimizer::VisitOperator(std::unique_ptr<LogicalOperator> &op) {
	LogicalOperatorVisitor::VisitOperatorChildren(*op);
	if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = op->Cast<LogicalComparisonJoin>();
	if (join.conditions.empty()) {
		return;
	}
	optional_idx inequality;
	bool outer_can_throw = false;
	bool inner_can_throw = false;
	for (idx_t i = 0; i < join.conditions.size(); i++) {
		auto &condition = join.conditions[i];
		if (!condition.IsComparison() || condition.GetLHS().IsVolatile() || condition.GetRHS().IsVolatile() ||
		    (!condition.IsEquality() && inequality.IsValid())) {
			return;
		}
		if (!condition.IsEquality()) {
			inequality = i;
		}
		outer_can_throw |= condition.GetLHS().CanThrow();
		inner_can_throw |= condition.GetRHS().CanThrow();
	}
	const bool has_keys = !inequality.IsValid() || join.conditions.size() > 1;
	const auto count_repeated_keys = [&](bool compares_every_row) {
		return inequality.IsValid() && !inner_can_throw && !(outer_can_throw && compares_every_row)
		           ? CountRepeatedKeys(join, join.conditions[inequality.GetIndex()])
		           : optional_idx();
	};
	switch (join.join_type) {
	case JoinType::SEMI:
	case JoinType::ANTI:
		if (const auto key_count = count_repeated_keys(!has_keys); key_count.IsValid()) {
			auto &condition = join.conditions[inequality.GetIndex()];
			if (condition.GetComparisonType() != ExpressionType::COMPARE_DISTINCT_FROM) {
				ReduceInnerSide(join, condition, key_count.GetIndex());
			}
		}
		break;
	case JoinType::SINGLE:
		if (HasUniqueKeys(join)) {
			join.join_type = JoinType::LEFT;
		} else if (has_keys && HasSmallerOuterSide(join)) {
			RestrictInnerSide(op);
		}
		break;
	case JoinType::MARK: {
		const auto key_count = count_repeated_keys(true);
		if ((key_count.IsValid() || (has_keys && HasSmallerOuterSide(join))) && IsNeverNull(join)) {
			if (key_count.IsValid()) {
				GroupInnerSide(op, inequality.GetIndex(), key_count.GetIndex());
			} else {
				RestrictInnerSide(op);
			}
		}
		break;
	}
	default:
		break;
	}
}

bool SubqueryJoinOptimizer::HasUniqueKeys(LogicalComparisonJoin &join) {
	std::vector<ColumnBinding> keys;
	for (auto &condition : join.conditions) {
		if (condition.IsEquality() && condition.GetRHS().GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			keys.push_back(condition.GetRHS().Cast<BoundColumnRefExpression>().Binding());
		}
	}
	return KeysAreUnique(*join.children[1], keys);
}

bool SubqueryJoinOptimizer::HasSmallerOuterSide(LogicalComparisonJoin &join) {
	std::reference_wrapper<const LogicalOperator> outer = *join.children[0];
	while (outer.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
	       outer.get().type == LogicalOperatorType::LOGICAL_FILTER) {
		outer = *outer.get().children[0];
	}
	if (outer.get().type == LogicalOperatorType::LOGICAL_CTE_REF && HasExternalCTEReferences(*join.children[1])) {
		return false;
	}
	const auto outer_rows = join.children[0]->EstimateCardinality(optimizer.context);
	const auto inner_rows = join.children[1]->EstimateCardinality(optimizer.context);
	return inner_rows >= MIN_RESTRICTED_ROWS && outer_rows <= inner_rows / MIN_INNER_ROWS_PER_OUTER_ROW;
}

bool SubqueryJoinOptimizer::IsNeverNull(LogicalComparisonJoin &join) {
	join.ResolveOperatorTypes();
	NotNullExpressionAnalyzer analyzer(optimizer.context, *root);
	return absl::c_all_of(join.conditions, [&](const JoinCondition &condition) {
		return condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
		       (analyzer.IsNotNull(*join.children[0], condition.GetLHS()) &&
		        analyzer.IsNotNull(*join.children[1], condition.GetRHS()));
	});
}

optional_idx SubqueryJoinOptimizer::CountRepeatedKeys(LogicalComparisonJoin &join, const JoinCondition &inequality) {
	if (!BoundsDecideInequality(optimizer.context, inequality.GetRHS().GetReturnType())) {
		return {};
	}
	if (join.conditions.size() == 1) {
		return 1;
	}
	RelationStatsExtractor stats_extractor(optimizer.context);
	const auto stats = stats_extractor.Extract(*join.children[1]);
	if (!stats || stats->cardinality < STANDARD_VECTOR_SIZE) {
		return {};
	}
	std::vector<DistinctCount> distinct_counts;
	for (auto &condition : join.conditions) {
		if (!condition.IsEquality()) {
			continue;
		}
		const auto distinct_count = MaxDistinctCount(condition.GetRHS(), *stats);
		if (!distinct_count) {
			return {};
		}
		distinct_counts.push_back(*distinct_count);
	}
	const auto key_count = RelationStatisticsHelper::EstimateDistinctCardinality(distinct_counts, stats->cardinality);
	return stats->cardinality / MIN_ROWS_PER_KEY >= key_count ? optional_idx(key_count) : optional_idx();
}

void SubqueryJoinOptimizer::ReduceInnerSide(LogicalComparisonJoin &join, JoinCondition &inequality, idx_t key_count) {
	auto aggregate = GroupByJoinKeys(optimizer.binder, join);
	auto compared = CompareWithBounds(optimizer.context, *aggregate, inequality);
	if (BoundComparisonExpression::IsComparison(*compared)) {
		auto &comparison = compared->Cast<BoundFunctionExpression>();
		inequality.RightReference() = std::move(BoundComparisonExpression::RightMutable(comparison));
	} else {
		inequality = JoinCondition(std::move(compared));
	}
	aggregate->children.push_back(std::move(join.children[1]));
	aggregate->ResolveOperatorTypes();
	aggregate->SetEstimatedCardinality(key_count);
	join.children[1] = std::move(aggregate);
	join.right_projection_map.clear();
}

void SubqueryJoinOptimizer::GroupInnerSide(std::unique_ptr<LogicalOperator> &op, idx_t inequality, idx_t key_count) {
	auto &binder = optimizer.binder;
	auto &join = op->Cast<LogicalComparisonJoin>();
	join.ResolveOperatorTypes();
	const auto outputs = join.GetColumnBindings();
	const auto output_types = join.types;

	auto aggregate = GroupByJoinKeys(binder, join);
	std::vector<std::unique_ptr<Expression>> found;
	found.push_back(CompareWithBounds(optimizer.context, *aggregate, join.conditions[inequality]));
	found.push_back(std::make_unique<BoundConstantExpression>(Value::BOOLEAN(false)));
	join.conditions.erase(join.conditions.begin() + NumericCast<int64_t>(inequality));

	auto projection =
	    std::make_unique<LogicalProjection>(binder.GenerateTableIndex(), std::vector<std::unique_ptr<Expression>>());
	ColumnBindingReplacer replacer;
	for (idx_t i = 0; i < outputs.size(); i++) {
		std::unique_ptr<Expression> column;
		if (outputs[i].table_index == join.mark_index) {
			auto marker =
			    std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN);
			marker->GetChildrenMutable() = std::move(found);
			column = std::move(marker);
		} else {
			column = std::make_unique<BoundColumnRefExpression>(output_types[i], outputs[i]);
		}
		replacer.replacement_bindings.emplace_back(outputs[i],
		                                           ColumnBinding(projection->table_index, ProjectionIndex(i)));
		projection->expressions.push_back(std::move(column));
	}
	aggregate->children.push_back(std::move(join.children[1]));
	aggregate->ResolveOperatorTypes();
	aggregate->SetEstimatedCardinality(key_count);
	join.children[1] = std::move(aggregate);
	join.join_type = JoinType::LEFT;
	join.left_projection_map.clear();
	join.right_projection_map.clear();
	if (op->has_estimated_cardinality) {
		projection->SetEstimatedCardinality(op->estimated_cardinality);
	}
	if (join.conditions.empty()) {
		op = LogicalCrossProduct::Create(std::move(join.children[0]), std::move(join.children[1]));
	}
	projection->children.push_back(std::move(op));
	projection->ResolveOperatorTypes();
	op = std::move(projection);
	replacer.stop_operator = op.get();
	replacer.VisitOperator(*root);
}

void SubqueryJoinOptimizer::RestrictInnerSide(std::unique_ptr<LogicalOperator> &op) {
	auto &binder = optimizer.binder;
	auto &join = op->Cast<LogicalComparisonJoin>();
	const auto outputs = join.GetColumnBindings();
	const auto columns = join.children[0]->GetColumnBindings();
	const auto outer_rows = join.children[0]->EstimateCardinality(optimizer.context);
	const auto estimated_cardinality = join.EstimateCardinality(optimizer.context);
	auto outer = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(), std::move(join.children[0]));
	outer->ResolveOperatorTypes();
	outer->SetEstimatedCardinality(outer_rows);

	const auto names = AggregateRewriteHelper::GenerateColumnNames("__correlated_column", columns.size());
	const auto cte_index = binder.GenerateTableIndex();
	const auto read_outer = [&](ColumnBindingReplacer &replacer) {
		auto ref = std::make_unique<LogicalCTERef>(binder.GenerateTableIndex(), cte_index, outer->types, names);
		ref->SetEstimatedCardinality(outer_rows);
		replacer.AddReplacements(columns, ref->GetColumnBindings());
		return ref;
	};
	ColumnBindingReplacer key_replacer;
	ColumnBindingReplacer row_replacer;
	auto keys = read_outer(key_replacer);
	join.children[0] = read_outer(row_replacer);

	auto restricted = std::make_unique<LogicalComparisonJoin>(JoinType::SEMI);
	for (auto &condition : join.conditions) {
		auto &operand = condition.LeftReference();
		if (condition.IsEquality()) {
			auto key = operand->Copy();
			key_replacer.VisitExpression(&key);
			restricted->conditions.emplace_back(condition.GetRHS().Copy(), std::move(key),
			                                    condition.GetComparisonType());
		}
		row_replacer.VisitExpression(&operand);
	}
	restricted->children.push_back(std::move(join.children[1]));
	restricted->children.push_back(std::move(keys));
	restricted->SetEstimatedCardinality(outer_rows);
	join.children[1] = std::move(restricted);

	auto cte = std::make_unique<LogicalMaterializedCTE>(Identifier(absl::StrCat("__correlated_rows_", cte_index.index)),
	                                                    cte_index, columns.size(), std::move(outer), std::move(op),
	                                                    CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
	cte->unordered = true;
	cte->SetEstimatedCardinality(estimated_cardinality);
	op = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(), std::move(cte));
	op->SetEstimatedCardinality(estimated_cardinality);
	ColumnBindingReplacer replacer;
	replacer.AddReplacements(outputs, op->GetColumnBindings());
	replacer.stop_operator = op.get();
	replacer.VisitOperator(*root);
}

} // namespace duckdb
