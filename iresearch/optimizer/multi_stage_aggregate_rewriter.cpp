////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/multi_stage_aggregate_rewriter.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <span>

#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/optimizer/aggregate_rewrite.hpp"
#include "iresearch/optimizer/aggregate_rewrite_helper.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

MultiStageAggregateRewriter::MultiStageAggregateRewriter(
  Optimizer& optimizer_p, AggregateRewritePolicy policy_p,
  bool rewrite_distinct_p,
  optional_ptr<const column_binding_map_t<std::unique_ptr<BaseStatistics>>>
    statistics_p)
  : optimizer(optimizer_p),
    policy(policy_p),
    rewrite_distinct(rewrite_distinct_p),
    statistics(statistics_p) {}

namespace {

struct DistinctAggregateSet {
  DistinctAggregateSet(idx_t source_index,
                       std::vector<std::unique_ptr<Expression>> keys)
    : source_index(source_index), keys(std::move(keys)) {
    aggregate_indices.push_back(source_index);
  }

  idx_t source_index;
  std::vector<idx_t> aggregate_indices;
  std::vector<std::unique_ptr<Expression>> keys;
  std::vector<std::unique_ptr<Expression>> order_expressions;
};

struct AggregateRewriteSet {
  AggregateRewriteSet(idx_t source_index,
                      std::unique_ptr<AggregateRewritePlan> plan_p)
    : plan(std::move(plan_p)) {
    aggregate_indices.push_back(source_index);
    results.push_back(std::move(plan->result));
  }

  std::unique_ptr<AggregateRewritePlan> plan;
  std::vector<idx_t> aggregate_indices;
  std::vector<std::unique_ptr<Expression>> results;
};

struct BranchResult {
  std::unique_ptr<LogicalOperator> plan;
  TableIndex table_index;
  std::vector<idx_t> aggregate_indices;
};

static optional_idx FindExpression(
  const std::vector<std::unique_ptr<Expression>>& expressions,
  const Expression& needle) {
  for (idx_t expr_idx = 0; expr_idx < expressions.size(); expr_idx++) {
    if (Expression::Equals(*expressions[expr_idx], needle)) {
      return expr_idx;
    }
  }
  return optional_idx();
}

static bool HaveEqualArguments(const BoundAggregateExpression& lhs,
                               const BoundAggregateExpression& rhs) {
  return absl::c_equal(lhs.GetChildren(), rhs.GetChildren(),
                       [](const auto& left, const auto& right) {
                         return Expression::Equals(*left, *right) &&
                                left->GetReturnType().EqualsIncludingCollation(
                                  right->GetReturnType());
                       });
}

static std::vector<std::unique_ptr<Expression>> DistinctKeys(
  ClientContext& context, const BoundAggregateExpression& aggregate) {
  const auto handling = aggregate.Function().GetCollationHandling();
  const bool are_keys =
    handling == FunctionCollationHandling::COMPARE_DISTINCT_ARGUMENTS ||
    handling == FunctionCollationHandling::COMPARE_ARGUMENTS;
  std::vector<std::unique_ptr<Expression>> keys;
  keys.reserve(aggregate.GetChildren().size());
  for (const auto& child : aggregate.GetChildren()) {
    auto& key = keys.emplace_back(child->Copy());
    if (!are_keys) {
      ExpressionBinder::PushCollation(context, key, key->GetReturnType(),
                                      CollationType::DISTINCT_COLLATIONS);
    }
  }
  return keys;
}

static void AddOrderExpressions(DistinctAggregateSet& set,
                                const BoundAggregateExpression& aggregate) {
  if (!aggregate.GetOrderBys()) {
    return;
  }
  for (auto& order : aggregate.GetOrderBys()->orders) {
    if (FindExpression(aggregate.GetChildren(), *order.expression).IsValid()) {
      continue;
    }
    if (!FindExpression(set.order_expressions, *order.expression).IsValid()) {
      set.order_expressions.push_back(order.expression->Copy());
    }
  }
}

static std::unique_ptr<BoundAggregateExpression> CreateFinalAggregate(
  const BoundAggregateExpression& source, const DistinctAggregateSet& set,
  TableIndex input_table, std::span<const ColumnBinding> values,
  idx_t order_column_offset,
  optional_idx filter_column_offset = optional_idx()) {
  auto result = downCast<BoundAggregateExpression>(source.Copy());
  result->GetAggregateTypeMutable() = AggregateType::NON_DISTINCT;
  result->GetChildrenMutable().clear();
  for (idx_t child_idx = 0; child_idx < source.GetChildren().size();
       child_idx++) {
    result->GetChildrenMutable().push_back(
      std::make_unique<BoundColumnRefExpression>(
        source.GetChildren()[child_idx]->GetReturnType(), values[child_idx]));
  }
  if (source.GetOrderBys()) {
    result->GetOrderBysMutable() = std::make_unique<BoundOrderModifier>();
    for (auto& order : source.GetOrderBys()->orders) {
      auto order_idx = FindExpression(source.GetChildren(), *order.expression);
      ColumnBinding column;
      if (order_idx.IsValid()) {
        column = values[order_idx.GetIndex()];
      } else {
        order_idx = FindExpression(set.order_expressions, *order.expression);
        D_ASSERT(order_idx.IsValid());
        column = ColumnBinding(
          input_table,
          ProjectionIndex(order_column_offset + order_idx.GetIndex()));
      }
      result->GetOrderBysMutable()->orders.emplace_back(
        order.type, order.null_order,
        std::make_unique<BoundColumnRefExpression>(
          order.expression->GetReturnType(), column));
    }
  } else {
    result->GetOrderBysMutable().reset();
  }
  if (filter_column_offset.IsValid()) {
    result->GetFilterMutable() = std::make_unique<BoundColumnRefExpression>(
      LogicalType::BOOLEAN,
      ColumnBinding(input_table,
                    ProjectionIndex(filter_column_offset.GetIndex())));
  } else {
    result->GetFilterMutable().reset();
  }
  return result;
}

static std::unique_ptr<LogicalOperator> CreateProjection(
  Optimizer& optimizer, std::unique_ptr<LogicalOperator> child,
  TableIndex child_group_index, TableIndex child_aggregate_index,
  const std::vector<std::unique_ptr<Expression>>& groups,
  const std::vector<std::unique_ptr<Expression>>& aggregates,
  const std::vector<idx_t>& aggregate_indices, TableIndex& projection_index) {
  std::vector<std::unique_ptr<Expression>> projection_expressions;
  projection_expressions.reserve(groups.size() + aggregate_indices.size());
  for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
    projection_expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      groups[group_idx]->GetReturnType(),
      ColumnBinding(child_group_index, ProjectionIndex(group_idx))));
  }
  for (idx_t aggregate_idx = 0; aggregate_idx < aggregate_indices.size();
       aggregate_idx++) {
    auto& source = aggregates[aggregate_indices[aggregate_idx]];
    projection_expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      source->GetReturnType(),
      ColumnBinding(child_aggregate_index, ProjectionIndex(aggregate_idx))));
  }
  projection_index = optimizer.binder.GenerateTableIndex();
  auto projection = std::make_unique<LogicalProjection>(
    projection_index, std::move(projection_expressions));
  projection->children.push_back(std::move(child));
  return std::move(projection);
}

static BranchResult CreateDistinctBranch(
  Optimizer& optimizer, LogicalAggregate& aggr, const DistinctAggregateSet& set,
  std::unique_ptr<LogicalOperator> input,
  const column_binding_map_t<ColumnBinding>& input_replacements) {
  const idx_t group_count = aggr.groups.size();
  auto& source_aggregate =
    downCast<BoundAggregateExpression>(*aggr.expressions[set.source_index]);

  std::vector<std::unique_ptr<Expression>> distinct_groups;
  distinct_groups.reserve(group_count + source_aggregate.GetChildren().size() +
                          set.order_expressions.size() +
                          (source_aggregate.GetFilter() ? 1 : 0));
  for (auto& group : aggr.groups) {
    distinct_groups.push_back(
      AggregateRewriteHelper::CopyAndRebind(*group, input_replacements));
  }
  auto distinct_group_index = optimizer.binder.GenerateTableIndex();
  auto distinct_aggregate_index = optimizer.binder.GenerateTableIndex();
  std::vector<std::unique_ptr<Expression>> representatives;
  std::vector<ColumnBinding> values;
  values.reserve(source_aggregate.GetChildren().size());
  for (size_t i = 0; i < source_aggregate.GetChildren().size(); ++i) {
    const auto& child = source_aggregate.GetChildren()[i];
    if (Expression::Equals(*child, *set.keys[i])) {
      values.emplace_back(distinct_group_index,
                          ProjectionIndex(distinct_groups.size()));
    } else {
      values.emplace_back(distinct_aggregate_index,
                          ProjectionIndex(representatives.size()));
      auto& context = optimizer.GetContext();
      std::vector<std::unique_ptr<Expression>> arguments;
      arguments.push_back(
        AggregateRewriteHelper::CopyAndRebind(*child, input_replacements));
      representatives.push_back(FunctionBinder{context}.BindAggregateFunction(
        GetBuiltinAggregateFunction(context, FirstFun::Name,
                                    {child->GetReturnType()}),
        std::move(arguments)));
    }
    distinct_groups.push_back(
      AggregateRewriteHelper::CopyAndRebind(*set.keys[i], input_replacements));
  }
  for (auto& order_expr : set.order_expressions) {
    distinct_groups.push_back(
      AggregateRewriteHelper::CopyAndRebind(*order_expr, input_replacements));
  }
  optional_idx filter_column_offset;
  if (source_aggregate.GetFilter()) {
    // Keeping FILTER as a deduplication key preserves argument evaluation and
    // groups with no qualifying rows.
    filter_column_offset = distinct_groups.size();
    distinct_groups.push_back(AggregateRewriteHelper::CopyAndRebind(
      *source_aggregate.GetFilter(), input_replacements));
  }

  auto distinct = std::make_unique<LogicalAggregate>(
    distinct_group_index, distinct_aggregate_index, std::move(representatives));
  distinct->groups = std::move(distinct_groups);
  distinct->children.push_back(std::move(input));

  std::vector<std::unique_ptr<Expression>> final_groups;
  final_groups.reserve(group_count);
  for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
    final_groups.push_back(std::make_unique<BoundColumnRefExpression>(
      aggr.groups[group_idx]->GetReturnType(),
      ColumnBinding(distinct_group_index, ProjectionIndex(group_idx))));
  }

  std::vector<std::unique_ptr<Expression>> final_aggregates;
  final_aggregates.reserve(set.aggregate_indices.size());
  const auto order_column_offset =
    group_count + source_aggregate.GetChildren().size();
  for (auto aggregate_idx : set.aggregate_indices) {
    auto& aggregate =
      downCast<BoundAggregateExpression>(*aggr.expressions[aggregate_idx]);
    final_aggregates.push_back(
      CreateFinalAggregate(aggregate, set, distinct_group_index, values,
                           order_column_offset, filter_column_offset));
  }

  auto final_group_index = optimizer.binder.GenerateTableIndex();
  auto final_aggregate_index = optimizer.binder.GenerateTableIndex();
  auto final = std::make_unique<LogicalAggregate>(
    final_group_index, final_aggregate_index, std::move(final_aggregates));
  final->groups = std::move(final_groups);
  final->children.push_back(std::move(distinct));
  if (aggr.has_estimated_cardinality) {
    final->SetEstimatedCardinality(aggr.estimated_cardinality);
  }

  BranchResult result;
  result.aggregate_indices = set.aggregate_indices;
  result.plan =
    CreateProjection(optimizer, std::move(final), final_group_index,
                     final_aggregate_index, aggr.groups, aggr.expressions,
                     result.aggregate_indices, result.table_index);
  return result;
}

static void RebindRewriteExpression(
  std::unique_ptr<Expression>& expr,
  const column_binding_map_t<ColumnBinding>& replacement_map) {
  if (!expr || replacement_map.empty()) {
    return;
  }
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>&) {
      auto entry = replacement_map.find(colref.Binding());
      if (entry != replacement_map.end()) {
        colref.BindingMutable() = entry->second;
      }
    });
}

static optional_idx FindExpression(
  const std::vector<std::unique_ptr<Expression>>& expressions,
  const std::vector<std::unique_ptr<Expression>>& additional,
  const Expression& needle) {
  auto result = FindExpression(expressions, needle);
  if (result.IsValid()) {
    return result;
  }
  for (idx_t expr_idx = 0; expr_idx < additional.size(); expr_idx++) {
    if (Expression::Equals(*additional[expr_idx], needle)) {
      return optional_idx(expressions.size() + expr_idx);
    }
  }
  return optional_idx();
}

static bool TryMergeRewrite(AggregateRewriteSet& target, idx_t source_index,
                            AggregateRewritePlan& candidate) {
  if (target.plan->stages.size() != candidate.stages.size() ||
      target.plan->result_stage != candidate.result_stage) {
    return false;
  }

  column_binding_map_t<ColumnBinding> replacements;
  std::vector<std::vector<std::unique_ptr<Expression>>> additions(
    candidate.stages.size());
  for (idx_t stage_idx = 0; stage_idx < candidate.stages.size(); stage_idx++) {
    auto& target_stage = target.plan->stages[stage_idx];
    auto& candidate_stage = candidate.stages[stage_idx];
    if (target_stage.groups.size() != candidate_stage.groups.size() ||
        target_stage.sources != candidate_stage.sources) {
      return false;
    }
    for (idx_t group_idx = 0; group_idx < candidate_stage.groups.size();
         group_idx++) {
      auto group = candidate_stage.groups[group_idx]->Copy();
      RebindRewriteExpression(group, replacements);
      if (!Expression::Equals(*target_stage.groups[group_idx], *group)) {
        return false;
      }
      replacements[ColumnBinding(candidate_stage.group_index,
                                 ProjectionIndex(group_idx))] =
        ColumnBinding(target_stage.group_index, ProjectionIndex(group_idx));
    }
    for (idx_t aggregate_idx = 0;
         aggregate_idx < candidate_stage.aggregates.size(); aggregate_idx++) {
      auto aggregate = candidate_stage.aggregates[aggregate_idx]->Copy();
      RebindRewriteExpression(aggregate, replacements);
      auto target_idx = FindExpression(target_stage.aggregates,
                                       additions[stage_idx], *aggregate);
      if (!target_idx.IsValid()) {
        target_idx =
          target_stage.aggregates.size() + additions[stage_idx].size();
        additions[stage_idx].push_back(std::move(aggregate));
      }
      replacements[ColumnBinding(candidate_stage.aggregate_index,
                                 ProjectionIndex(aggregate_idx))] =
        ColumnBinding(target_stage.aggregate_index,
                      ProjectionIndex(target_idx.GetIndex()));
    }
  }

  auto result = std::move(candidate.result);
  RebindRewriteExpression(result, replacements);
  for (idx_t stage_idx = 0; stage_idx < additions.size(); stage_idx++) {
    for (auto& aggregate : additions[stage_idx]) {
      target.plan->stages[stage_idx].aggregates.push_back(std::move(aggregate));
    }
  }
  target.aggregate_indices.push_back(source_index);
  target.results.push_back(std::move(result));
  return true;
}

static BranchResult CreateRewriteBranch(
  Optimizer& optimizer, LogicalAggregate& aggr, AggregateRewriteSet& set,
  std::unique_ptr<LogicalOperator> input,
  const column_binding_map_t<ColumnBinding>& input_replacements) {
  if (set.plan->stages.empty() ||
      set.plan->result_stage >= set.plan->stages.size()) {
    throw InternalException("Invalid aggregate rewrite plan");
  }

  for (auto& stage : set.plan->stages) {
    for (auto& group : stage.groups) {
      RebindRewriteExpression(group, input_replacements);
    }
    for (auto& aggregate : stage.aggregates) {
      RebindRewriteExpression(aggregate, input_replacements);
    }
  }
  for (auto& result : set.results) {
    if (!result) {
      throw InternalException(
        "Aggregate rewrite plan has no result expression");
    }
    RebindRewriteExpression(result, input_replacements);
  }

  idx_t input_consumers = 0;
  std::vector<idx_t> stage_consumers(set.plan->stages.size(), 0);
  for (idx_t stage_idx = 0; stage_idx < set.plan->stages.size(); stage_idx++) {
    auto& stage = set.plan->stages[stage_idx];
    if (stage.sources.empty()) {
      throw InternalException("Aggregate rewrite stage has no source");
    }
    if (stage.groups.size() < aggr.groups.size()) {
      throw InternalException(
        "Aggregate rewrite stage does not preserve the original groups");
    }
    for (idx_t group_idx = 0; group_idx < aggr.groups.size(); group_idx++) {
      if (stage.groups[group_idx]->GetReturnType() !=
          aggr.groups[group_idx]->GetReturnType()) {
        throw InternalException(
          "Aggregate rewrite stage changed an original group type");
      }
    }
    for (auto& source : stage.sources) {
      if (source.type == AggregateRewriteSourceType::INPUT) {
        input_consumers++;
        if (stage.sources.size() != 1) {
          throw InternalException(
            "Aggregate rewrite input cannot be joined directly to another "
            "source");
        }
      } else if (source.stage_index >= stage_idx) {
        throw InternalException(
          "Aggregate rewrite plan is not topologically ordered");
      } else {
        stage_consumers[source.stage_index]++;
      }
    }
  }
  stage_consumers[set.plan->result_stage]++;
  for (auto count : stage_consumers) {
    if (count == 0) {
      throw InternalException(
        "Aggregate rewrite plan contains an unused stage");
    }
  }

  input->ResolveOperatorTypes();
  auto input_types = input->types;
  auto input_bindings = input->GetColumnBindings();
  auto input_names = AggregateRewriteHelper::GenerateColumnNames(
    "__aggregate_rewrite_input", input_types.size());
  optional_idx input_cte_index;
  if (input_consumers > 1) {
    input_cte_index = optimizer.binder.GenerateTableIndex().index;
    input = LogicalProjection::CreateIdentity(
      optimizer.binder.GenerateTableIndex(), std::move(input));
  }

  struct StageOutput {
    std::unique_ptr<LogicalOperator> plan;
    std::vector<LogicalType> types;
    std::vector<Identifier> names;
    std::vector<ColumnBinding> bindings;
    optional_idx cte_index;
  };
  std::vector<StageOutput> outputs(set.plan->stages.size());

  for (idx_t stage_idx = 0; stage_idx < set.plan->stages.size(); stage_idx++) {
    auto& stage = set.plan->stages[stage_idx];
    std::vector<std::unique_ptr<LogicalOperator>> sources;
    std::vector<std::vector<ColumnBinding>> source_groups;
    for (auto& source : stage.sources) {
      column_binding_map_t<ColumnBinding> replacements;
      if (source.type == AggregateRewriteSourceType::INPUT) {
        if (input_cte_index.IsValid()) {
          sources.push_back(AggregateRewriteHelper::CreateCTERef(
            optimizer, TableIndex(input_cte_index.GetIndex()), input_types,
            input_names, input_bindings, replacements));
        } else {
          // The validation above guarantees that the input is moved exactly
          // once when no CTE is needed.
          sources.push_back(
            std::move(input));  // NOLINT(bugprone-use-after-move)
        }
      } else {
        auto& source_stage = set.plan->stages[source.stage_index];
        auto& source_output = outputs[source.stage_index];
        if (source_output.cte_index.IsValid()) {
          sources.push_back(AggregateRewriteHelper::CreateCTERef(
            optimizer, TableIndex(source_output.cte_index.GetIndex()),
            source_output.types, source_output.names, source_output.bindings,
            replacements));
          auto bindings = sources.back()->GetColumnBindings();
          source_groups.emplace_back(
            bindings.begin(),
            bindings.begin() +
              NumericCast<std::vector<ColumnBinding>::difference_type>(
                aggr.groups.size()));
        } else {
          sources.push_back(std::move(source_output.plan));
          std::vector<ColumnBinding> groups;
          groups.reserve(aggr.groups.size());
          for (idx_t group_idx = 0; group_idx < aggr.groups.size();
               group_idx++) {
            groups.emplace_back(source_stage.group_index,
                                ProjectionIndex(group_idx));
          }
          source_groups.push_back(std::move(groups));
        }
      }
      for (auto& group : stage.groups) {
        RebindRewriteExpression(group, replacements);
      }
      for (auto& aggregate : stage.aggregates) {
        RebindRewriteExpression(aggregate, replacements);
      }
    }

    std::unique_ptr<LogicalOperator> current = std::move(sources[0]);
    if (sources.size() > 1) {
      D_ASSERT(source_groups.size() == sources.size());
      if (aggr.groups.empty()) {
        for (idx_t source_idx = 1; source_idx < sources.size(); source_idx++) {
          current = LogicalCrossProduct::Create(std::move(current),
                                                std::move(sources[source_idx]));
        }
      } else {
        for (idx_t source_idx = 1; source_idx < sources.size(); source_idx++) {
          auto join = std::make_unique<LogicalComparisonJoin>(JoinType::INNER);
          for (idx_t group_idx = 0; group_idx < aggr.groups.size();
               group_idx++) {
            auto left = std::make_unique<BoundColumnRefExpression>(
              aggr.groups[group_idx]->GetReturnType(),
              source_groups[0][group_idx]);
            auto right = std::make_unique<BoundColumnRefExpression>(
              aggr.groups[group_idx]->GetReturnType(),
              source_groups[source_idx][group_idx]);
            join->conditions.emplace_back(
              std::move(left), std::move(right),
              ExpressionType::COMPARE_NOT_DISTINCT_FROM);
          }
          join->children.push_back(std::move(current));
          join->children.push_back(std::move(sources[source_idx]));
          current = std::move(join);
        }
      }
    }

    auto& output = outputs[stage_idx];
    output.types.reserve(stage.groups.size() + stage.aggregates.size());
    output.bindings.reserve(stage.groups.size() + stage.aggregates.size());
    for (idx_t group_idx = 0; group_idx < stage.groups.size(); group_idx++) {
      output.types.push_back(stage.groups[group_idx]->GetReturnType());
      output.bindings.emplace_back(stage.group_index,
                                   ProjectionIndex(group_idx));
    }
    for (idx_t aggregate_idx = 0; aggregate_idx < stage.aggregates.size();
         aggregate_idx++) {
      output.types.push_back(stage.aggregates[aggregate_idx]->GetReturnType());
      output.bindings.emplace_back(stage.aggregate_index,
                                   ProjectionIndex(aggregate_idx));
    }
    output.names = AggregateRewriteHelper::GenerateColumnNames(
      "__aggregate_rewrite_stage", output.types.size());
    if (stage_consumers[stage_idx] > 1) {
      output.cte_index = optimizer.binder.GenerateTableIndex().index;
    }

    auto aggregate = std::make_unique<LogicalAggregate>(
      stage.group_index, stage.aggregate_index, std::move(stage.aggregates));
    aggregate->groups = std::move(stage.groups);
    aggregate->children.push_back(std::move(current));
    if (stage_idx == set.plan->result_stage && aggr.has_estimated_cardinality) {
      aggregate->SetEstimatedCardinality(aggr.estimated_cardinality);
    }
    output.plan = std::move(aggregate);
  }

  auto& final_output = outputs[set.plan->result_stage];
  column_binding_map_t<ColumnBinding> final_replacements;
  std::unique_ptr<LogicalOperator> current;
  std::vector<ColumnBinding> final_bindings;
  if (final_output.cte_index.IsValid()) {
    current = AggregateRewriteHelper::CreateCTERef(
      optimizer, TableIndex(final_output.cte_index.GetIndex()),
      final_output.types, final_output.names, final_output.bindings,
      final_replacements);
    final_bindings = current->GetColumnBindings();
    for (auto& result : set.results) {
      RebindRewriteExpression(result, final_replacements);
    }
  } else {
    current = std::move(final_output.plan);
    final_bindings = final_output.bindings;
  }

  std::vector<std::unique_ptr<Expression>> projection_expressions;
  projection_expressions.reserve(aggr.groups.size() + set.results.size());
  for (idx_t group_idx = 0; group_idx < aggr.groups.size(); group_idx++) {
    projection_expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      aggr.groups[group_idx]->GetReturnType(), final_bindings[group_idx]));
  }
  for (idx_t result_idx = 0; result_idx < set.results.size(); result_idx++) {
    D_ASSERT(
      set.results[result_idx]->GetReturnType() ==
      aggr.expressions[set.aggregate_indices[result_idx]]->GetReturnType());
    projection_expressions.push_back(std::move(set.results[result_idx]));
  }

  BranchResult result;
  result.aggregate_indices = set.aggregate_indices;
  result.table_index = optimizer.binder.GenerateTableIndex();
  auto projection = std::make_unique<LogicalProjection>(
    result.table_index, std::move(projection_expressions));
  projection->children.push_back(std::move(current));
  result.plan = std::move(projection);

  for (idx_t stage_idx = outputs.size(); stage_idx > 0; stage_idx--) {
    auto& output = outputs[stage_idx - 1];
    if (!output.cte_index.IsValid()) {
      continue;
    }
    auto cte_name = Identifier(
      absl::StrCat("__aggregate_rewrite_stage_", output.cte_index.GetIndex()));
    result.plan = std::make_unique<LogicalMaterializedCTE>(
      std::move(cte_name), TableIndex(output.cte_index.GetIndex()),
      output.types.size(), std::move(output.plan), std::move(result.plan),
      CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
  }
  if (input_cte_index.IsValid()) {
    auto cte_name = Identifier(
      absl::StrCat("__aggregate_rewrite_input_", input_cte_index.GetIndex()));
    result.plan = std::make_unique<LogicalMaterializedCTE>(
      std::move(cte_name), TableIndex(input_cte_index.GetIndex()),
      input_types.size(), std::move(input), std::move(result.plan),
      CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
  }
  return result;
}

static BranchResult CreateRegularBranch(
  Optimizer& optimizer, LogicalAggregate& aggr,
  const std::vector<idx_t>& aggregate_indices,
  std::unique_ptr<LogicalOperator> input,
  const column_binding_map_t<ColumnBinding>& input_replacements) {
  std::vector<std::unique_ptr<Expression>> regular_groups;
  regular_groups.reserve(aggr.groups.size());
  for (auto& group : aggr.groups) {
    regular_groups.push_back(
      AggregateRewriteHelper::CopyAndRebind(*group, input_replacements));
  }

  std::vector<std::unique_ptr<Expression>> regular_aggregates;
  regular_aggregates.reserve(aggregate_indices.size());
  for (auto aggregate_idx : aggregate_indices) {
    regular_aggregates.push_back(AggregateRewriteHelper::CopyAndRebind(
      *aggr.expressions[aggregate_idx], input_replacements));
  }

  auto regular_group_index = optimizer.binder.GenerateTableIndex();
  auto regular_aggregate_index = optimizer.binder.GenerateTableIndex();
  auto regular = std::make_unique<LogicalAggregate>(
    regular_group_index, regular_aggregate_index,
    std::move(regular_aggregates));
  regular->groups = std::move(regular_groups);
  regular->children.push_back(std::move(input));
  if (aggr.has_estimated_cardinality) {
    regular->SetEstimatedCardinality(aggr.estimated_cardinality);
  }

  BranchResult result;
  result.aggregate_indices = aggregate_indices;
  result.plan =
    CreateProjection(optimizer, std::move(regular), regular_group_index,
                     regular_aggregate_index, aggr.groups, aggr.expressions,
                     result.aggregate_indices, result.table_index);
  return result;
}

static std::unique_ptr<LogicalOperator> JoinBranches(
  const std::vector<BranchResult>& branches,
  std::vector<std::unique_ptr<LogicalOperator>> branch_plans,
  const std::vector<std::unique_ptr<Expression>>& groups) {
  D_ASSERT(!branch_plans.empty());
  if (groups.empty()) {
    // Ungrouped aggregate branches each produce one row, including for empty
    // inputs.
    auto result = std::move(branch_plans[0]);
    for (idx_t branch_idx = 1; branch_idx < branch_plans.size(); branch_idx++) {
      result = LogicalCrossProduct::Create(std::move(result),
                                           std::move(branch_plans[branch_idx]));
    }
    return result;
  }

  // Every branch consumes the same rows and retains every original group;
  // null-safe inner joins preserve NULL keys.
  auto result = std::move(branch_plans[0]);
  const auto anchor_table = branches[0].table_index;
  for (idx_t branch_idx = 1; branch_idx < branch_plans.size(); branch_idx++) {
    auto join = std::make_unique<LogicalComparisonJoin>(JoinType::INNER);
    for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
      auto left = std::make_unique<BoundColumnRefExpression>(
        groups[group_idx]->GetReturnType(),
        ColumnBinding(anchor_table, ProjectionIndex(group_idx)));
      auto right = std::make_unique<BoundColumnRefExpression>(
        groups[group_idx]->GetReturnType(),
        ColumnBinding(branches[branch_idx].table_index,
                      ProjectionIndex(group_idx)));
      join->conditions.emplace_back(std::move(left), std::move(right),
                                    ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    }
    join->children.push_back(std::move(result));
    join->children.push_back(std::move(branch_plans[branch_idx]));
    result = std::move(join);
  }
  return result;
}

}  // namespace

bool MultiStageAggregateRewriter::ShouldRewrite(
  const BoundAggregateExpression& aggregate, const LogicalAggregate& op) const {
  if (!aggregate.Function().HasRewriteCallback() ||
      aggregate.StateExportMode() == AggregateStateExportMode::STATE_EXPORT ||
      aggregate.Function().GetRewritePolicy() != policy) {
    return false;
  }
  if (policy == AggregateRewritePolicy::MANDATORY) {
    return true;
  }
  const auto optimizer_type = aggregate.Function().GetRewriteOptimizerType();
  if (optimizer_type == OptimizerType::INVALID ||
      optimizer.OptimizerDisabled(optimizer_type)) {
    return false;
  }
  if (policy != AggregateRewritePolicy::COST_BASED) {
    return true;
  }
  if (!statistics || !aggregate.Function().GetRewriteCostCallback()) {
    return false;
  }

  optional_idx input_cardinality;
  if (!op.children.empty() && op.children[0]->has_estimated_cardinality) {
    input_cardinality = op.children[0]->estimated_cardinality;
  }
  std::vector<optional_ptr<const BaseStatistics>> argument_statistics;
  argument_statistics.reserve(aggregate.GetChildren().size());
  for (auto& child : aggregate.GetChildren()) {
    optional_ptr<const BaseStatistics> child_statistics;
    if (child->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      auto entry =
        statistics->find(downCast<BoundColumnRefExpression>(*child).Binding());
      if (entry != statistics->end()) {
        child_statistics = entry->second.get();
      }
    }
    argument_statistics.push_back(child_statistics);
  }
  AggregateRewriteInput rewrite_input(optimizer, op, aggregate);
  AggregateRewriteCostInput cost_input(rewrite_input, input_cardinality,
                                       std::move(argument_statistics));
  return aggregate.Function().GetRewriteCostCallback()(cost_input);
}

bool MultiStageAggregateRewriter::TryRewrite(
  std::unique_ptr<LogicalOperator>& op) {
  if (op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
      op->children.size() != 1) {
    return false;
  }
  auto& aggr = downCast<LogicalAggregate>(*op);
  if (aggr.grouping_sets.size() > 1 || aggr.expressions.empty()) {
    return false;
  }
  if (aggr.grouping_sets.size() == 1) {
    if (aggr.grouping_sets[0].size() != aggr.groups.size()) {
      return false;
    }
    for (idx_t group_idx = 0; group_idx < aggr.groups.size(); group_idx++) {
      if (aggr.grouping_sets[0].find(ProjectionIndex(group_idx)) ==
          aggr.grouping_sets[0].end()) {
        return false;
      }
    }
  }

  bool has_rewrite = false;
  std::vector<bool> rewrite_candidates(aggr.expressions.size(), false);
  for (idx_t aggregate_idx = 0; aggregate_idx < aggr.expressions.size();
       aggregate_idx++) {
    auto& expr = aggr.expressions[aggregate_idx];
    if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
      return false;
    }
    auto& aggregate = downCast<BoundAggregateExpression>(*expr);
    if (rewrite_distinct && aggregate.IsDistinct()) {
      has_rewrite = true;
      continue;
    }
    if (ShouldRewrite(aggregate, aggr)) {
      rewrite_candidates[aggregate_idx] = true;
      has_rewrite = true;
    }
  }
  if (!has_rewrite) {
    return false;
  }

  AggregateRewriteHelper::StageVolatileAggregateInputs(optimizer, aggr,
                                                       op->children[0]);

  std::vector<DistinctAggregateSet> distinct_sets;
  std::vector<AggregateRewriteSet> rewrite_sets;
  std::vector<idx_t> regular_aggregates;
  for (idx_t aggregate_idx = 0; aggregate_idx < aggr.expressions.size();
       aggregate_idx++) {
    auto& expr = aggr.expressions[aggregate_idx];
    auto& aggregate = downCast<BoundAggregateExpression>(*expr);
    if (rewrite_candidates[aggregate_idx]) {
      AggregateRewriteInput rewrite_input(optimizer, aggr, aggregate);
      auto rewrite = aggregate.Function().GetRewriteCallback()(rewrite_input);
      if (!rewrite) {
        throw InternalException(
          "Selected aggregate rewrite did not return a plan");
      }
      bool merged = false;
      for (auto& set : rewrite_sets) {
        if (TryMergeRewrite(set, aggregate_idx, *rewrite)) {
          merged = true;
          break;
        }
      }
      if (!merged) {
        rewrite_sets.emplace_back(aggregate_idx, std::move(rewrite));
      }
      continue;
    }
    if (!rewrite_distinct || !aggregate.IsDistinct()) {
      regular_aggregates.push_back(aggregate_idx);
      continue;
    }
    auto keys = DistinctKeys(optimizer.GetContext(), aggregate);
    bool found_match = false;
    for (auto& set : distinct_sets) {
      auto& other =
        downCast<BoundAggregateExpression>(*aggr.expressions[set.source_index]);
      if (HaveEqualArguments(aggregate, other) &&
          Expression::ListEquals(keys, set.keys) &&
          Expression::Equals(aggregate.GetFilter(), other.GetFilter())) {
        set.aggregate_indices.push_back(aggregate_idx);
        AddOrderExpressions(set, aggregate);
        found_match = true;
        break;
      }
    }
    if (!found_match) {
      distinct_sets.emplace_back(aggregate_idx, std::move(keys));
      AddOrderExpressions(distinct_sets.back(), aggregate);
    }
  }
  if (distinct_sets.empty() && rewrite_sets.empty()) {
    return false;
  }

  const bool needs_cte = distinct_sets.size() + rewrite_sets.size() +
                           (regular_aggregates.empty() ? 0 : 1) >
                         1;
  std::vector<LogicalType> input_types;
  std::vector<Identifier> input_names;
  std::vector<ColumnBinding> input_bindings;
  TableIndex cte_index;
  if (needs_cte) {
    op->children[0]->ResolveOperatorTypes();
    input_types = op->children[0]->types;
    input_names = AggregateRewriteHelper::GenerateColumnNames(
      "__aggregate_input", input_types.size());
    input_bindings = op->children[0]->GetColumnBindings();
    cte_index = optimizer.binder.GenerateTableIndex();
    op->children[0] = LogicalProjection::CreateIdentity(
      optimizer.binder.GenerateTableIndex(), std::move(op->children[0]));
  }

  std::vector<BranchResult> branches;
  std::vector<std::unique_ptr<LogicalOperator>> branch_plans;
  auto CreateBranchInput =
    [&](column_binding_map_t<ColumnBinding>& input_replacements) {
      if (!needs_cte) {
        return std::move(op->children[0]);
      }
      return AggregateRewriteHelper::CreateCTERef(
        optimizer, cte_index, input_types, input_names, input_bindings,
        input_replacements);
    };

  for (auto& set : distinct_sets) {
    column_binding_map_t<ColumnBinding> input_replacements;
    auto branch = CreateDistinctBranch(optimizer, aggr, set,
                                       CreateBranchInput(input_replacements),
                                       input_replacements);
    branch_plans.push_back(std::move(branch.plan));
    branches.push_back(std::move(branch));
  }
  for (auto& set : rewrite_sets) {
    column_binding_map_t<ColumnBinding> input_replacements;
    auto branch = CreateRewriteBranch(optimizer, aggr, set,
                                      CreateBranchInput(input_replacements),
                                      input_replacements);
    branch_plans.push_back(std::move(branch.plan));
    branches.push_back(std::move(branch));
  }
  if (!regular_aggregates.empty()) {
    column_binding_map_t<ColumnBinding> input_replacements;
    auto branch = CreateRegularBranch(optimizer, aggr, regular_aggregates,
                                      CreateBranchInput(input_replacements),
                                      input_replacements);
    branch_plans.push_back(std::move(branch.plan));
    branches.push_back(std::move(branch));
  }

  std::vector<ColumnBinding> aggregate_bindings(aggr.expressions.size());
  for (auto& branch : branches) {
    for (idx_t local_idx = 0; local_idx < branch.aggregate_indices.size();
         local_idx++) {
      aggregate_bindings[branch.aggregate_indices[local_idx]] = ColumnBinding(
        branch.table_index, ProjectionIndex(aggr.groups.size() + local_idx));
    }
  }

  auto joined = JoinBranches(branches, std::move(branch_plans), aggr.groups);

  std::vector<std::unique_ptr<Expression>> projection_expressions;
  projection_expressions.reserve(aggr.groups.size() + aggr.expressions.size() +
                                 aggr.grouping_functions.size());
  const auto final_projection_index = optimizer.binder.GenerateTableIndex();
  for (idx_t group_idx = 0; group_idx < aggr.groups.size(); group_idx++) {
    projection_expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      aggr.groups[group_idx]->GetReturnType(),
      ColumnBinding(branches[0].table_index, ProjectionIndex(group_idx))));
    replacement_map[ColumnBinding(aggr.group_index,
                                  ProjectionIndex(group_idx))] =
      ColumnBinding(final_projection_index, ProjectionIndex(group_idx));
  }
  for (idx_t aggregate_idx = 0; aggregate_idx < aggr.expressions.size();
       aggregate_idx++) {
    projection_expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      aggr.expressions[aggregate_idx]->GetReturnType(),
      aggregate_bindings[aggregate_idx]));
    replacement_map[ColumnBinding(aggr.aggregate_index,
                                  ProjectionIndex(aggregate_idx))] =
      ColumnBinding(final_projection_index,
                    ProjectionIndex(aggr.groups.size() + aggregate_idx));
  }
  for (idx_t grouping_idx = 0; grouping_idx < aggr.grouping_functions.size();
       grouping_idx++) {
    projection_expressions.push_back(
      std::make_unique<BoundConstantExpression>(Value::BIGINT(0)));
    replacement_map[ColumnBinding(aggr.groupings_index,
                                  ProjectionIndex(grouping_idx))] =
      ColumnBinding(final_projection_index,
                    ProjectionIndex(aggr.groups.size() +
                                    aggr.expressions.size() + grouping_idx));
  }

  std::unique_ptr<LogicalOperator> result = std::make_unique<LogicalProjection>(
    final_projection_index, std::move(projection_expressions));
  result->children.push_back(std::move(joined));
  if (aggr.has_estimated_cardinality) {
    result->SetEstimatedCardinality(aggr.estimated_cardinality);
  }

  if (needs_cte) {
    // DEFAULT keeps the shared input eligible for direct streaming fan-out
    // during CTE planning.
    auto cte_name =
      Identifier(absl::StrCat("__aggregate_cte_", cte_index.index));
    result = std::make_unique<LogicalMaterializedCTE>(
      std::move(cte_name), cte_index, input_types.size(),
      std::move(op->children[0]), std::move(result),
      CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
    if (aggr.has_estimated_cardinality) {
      result->SetEstimatedCardinality(aggr.estimated_cardinality);
    }
  }

  result->ResolveOperatorTypes();
  op = std::move(result);
  changed = true;
  return true;
}

void MultiStageAggregateRewriter::VisitOperator(
  std::unique_ptr<LogicalOperator>& op) {
  LogicalOperatorVisitor::VisitOperator(op);
  TryRewrite(op);
}

bool MultiStageAggregateRewriter::WasChanged() const { return changed; }

std::unique_ptr<Expression> MultiStageAggregateRewriter::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  auto entry = replacement_map.find(expr.Binding());
  if (entry != replacement_map.end()) {
    expr.BindingMutable() = entry->second;
  }
  return nullptr;
}

}  // namespace duckdb
