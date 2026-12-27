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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <cmath>

#include "iresearch/execution/operator/aggregate/physical_streaming_window.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/aggregate_rewrite_helper.hpp"
#include "iresearch/optimizer/build_probe_side_optimizer.hpp"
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
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/logical_operator_repeatability.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/unique_keys.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

constexpr idx_t MIN_ROWS_PER_KEY = 1024;
constexpr idx_t MIN_INNER_ROWS_PER_JOINED_KEY = 4;
constexpr idx_t MIN_OUTER_ROWS_PER_JOINED_KEY = 3;
constexpr idx_t MIN_INNER_KEYS_PER_OUTER_KEY = 4;
constexpr idx_t MIN_KEYS_PER_HELD_KEY = 2;
constexpr idx_t MIN_INNER_ROWS_PER_MATCHING_ROW = 8;
constexpr idx_t MAX_OUTER_ROWS_PER_KEY = 32;
constexpr idx_t MAX_PAIRED_OUTER_ROWS = 64;
constexpr idx_t ROWS_PER_UNCOUNTED_KEY = 8;
constexpr idx_t MIN_RESTRICTED_ROWS = 100000;
constexpr idx_t MIN_RESTRICTED_GROUPED_ROWS = STANDARD_VECTOR_SIZE;

std::optional<ColumnBinding> FindOnlyColumn(const Expression& expr) {
  std::optional<ColumnBinding> result;
  bool several_columns = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      several_columns |= result && *result != colref.Binding();
      result = colref.Binding();
    });
  return several_columns ? std::nullopt : result;
}

std::optional<DistinctCount> MaxDistinctCount(const Expression& expr,
                                              const RelationStats& stats) {
  const auto column = FindOnlyColumn(expr);
  auto column_stats = column ? stats.GetColumnStats(*column) : nullptr;
  return column_stats ? std::optional(column_stats->distinct_count)
                      : std::nullopt;
}

bool ReadsGroup(const LogicalOperator& groups, const Expression& key) {
  std::reference_wrapper<const LogicalOperator> op = groups;
  auto column = FindOnlyColumn(key);
  while (column) {
    if (op.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      return column->table_index ==
             downCast<LogicalAggregate>(op.get()).group_index;
    }
    if (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
      auto& projection = downCast<LogicalProjection>(op.get());
      if (column->table_index != projection.table_index) {
        return false;
      }
      column = FindOnlyColumn(projection.GetExpression(*column));
    }
    const auto source = SubqueryJoinOptimizer::RowSource(op);
    if (!source) {
      return false;
    }
    op = *source;
  }
  return false;
}

bool IsKey(const JoinCondition& condition, bool only_null_safe) {
  return only_null_safe ? condition.GetComparisonType() ==
                            ExpressionType::COMPARE_NOT_DISTINCT_FROM
                        : condition.IsEquality();
}

template<typename IsKey>
std::vector<idx_t> FindKeys(const LogicalComparisonJoin& join, IsKey is_key) {
  std::vector<idx_t> result;
  for (idx_t i = 0; i < join.conditions.size(); i++) {
    if (is_key(join.conditions[i])) {
      result.push_back(i);
    }
  }
  return result;
}

const Expression& KeyOf(const JoinCondition& condition, idx_t side) {
  return side == 0 ? condition.GetLHS() : condition.GetRHS();
}

bool IsRangeComparison(const JoinCondition& condition) {
  return JoinFilterPushdownUtil::IsRangeComparison(
    condition.GetComparisonType());
}

bool ComparesTexts(const LogicalComparisonJoin& join) {
  return absl::c_any_of(join.conditions, [](const JoinCondition& condition) {
    return condition.IsEquality() &&
           !TypeIsConstantSize(
             condition.GetRHS().GetReturnType().InternalType());
  });
}

bool HasManyOuterRows(ClientContext& context, LogicalComparisonJoin& join,
                      idx_t inner_rows_per_outer_row) {
  return join.children[0]->EstimateCardinality(context) >=
         join.children[1]->EstimateCardinality(context) /
           inner_rows_per_outer_row;
}

}  // namespace

class SubqueryJoinOptimizer::JoinEstimates {
 public:
  JoinEstimates(ClientContext& context, LogicalComparisonJoin& join,
                bool only_null_safe_keys = false)
    : JoinEstimates(context, join,
                    FindKeys(join, [&](const JoinCondition& condition) {
                      return IsKey(condition, only_null_safe_keys);
                    })) {}

  JoinEstimates(ClientContext& context, LogicalComparisonJoin& join,
                std::vector<idx_t> keys)
    : context(context), join(join), keys(std::move(keys)) {}

  idx_t Rows(idx_t side) const {
    return join.children[side]->EstimateCardinality(context);
  }

  idx_t RowsInRange(idx_t side) const {
    std::reference_wrapper<LogicalOperator> op = *join.children[side];
    while (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
           op.get().type == LogicalOperatorType::LOGICAL_FILTER) {
      op = *op.get().children[0];
    }
    const auto rows = Rows(side);
    return op.get().type == LogicalOperatorType::LOGICAL_GET
             ? std::min(rows, RelationStatisticsHelper::EstimateRowsInRange(
                                downCast<LogicalGet>(op.get()), context))
             : rows;
  }

  idx_t RowsRead(idx_t side) const {
    auto rows = Rows(side);
    std::reference_wrapper<LogicalOperator> op = *join.children[side];
    while (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
           op.get().type ==
             LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      const bool groups_rows =
        op.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
      op = *op.get().children[0];
      if (groups_rows) {
        rows = std::max(rows, op.get().EstimateCardinality(context));
      }
    }
    return rows;
  }

  bool GroupsInnerRows() const { return RowsRead(1) > Rows(1); }

  double Size(idx_t side, idx_t rows) const {
    join.children[side]->ResolveOperatorTypes();
    return BuildProbeSideOptimizer::GetBuildSize(join.children[side]->types,
                                                 rows);
  }

  optional_ptr<const RelationStats> Statistics(idx_t side) {
    if (!extracted[side]) {
      RelationStatsExtractor extractor(context);
      if (const auto extracted_statistics =
            extractor.Extract(*join.children[side])) {
        statistics[side] = *extracted_statistics;
      }
      extracted[side] = true;
    }
    return statistics[side] ? &*statistics[side] : nullptr;
  }

  std::optional<idx_t> CountKeys(idx_t side) {
    const auto stats = Statistics(side);
    if (!stats) {
      return std::nullopt;
    }
    std::vector<DistinctCount> distinct_counts;
    for (auto key : keys) {
      const auto distinct_count =
        MaxDistinctCount(KeyOf(join.conditions[key], side), *stats);
      if (!distinct_count) {
        return std::nullopt;
      }
      distinct_counts.push_back(*distinct_count);
    }
    return RelationStatisticsHelper::EstimateDistinctCardinality(
      distinct_counts, stats->cardinality);
  }

  idx_t Keys(idx_t side) {
    const auto rows = Rows(side);
    return std::min(rows, CountKeys(side).value_or(rows));
  }

  idx_t Groups(idx_t side) {
    const auto rows = Rows(side);
    const auto stats = Statistics(side);
    double groups = 1;
    for (auto key : keys) {
      const auto distinct_count =
        stats ? MaxDistinctCount(KeyOf(join.conditions[key], side), *stats)
              : std::nullopt;
      if (!distinct_count) {
        return rows;
      }
      groups *= static_cast<double>(distinct_count->distinct_count);
    }
    return groups < static_cast<double>(rows) ? LossyNumericCast<idx_t>(groups)
                                              : rows;
  }

  bool HasCountedKeys(
    idx_t side, DistinctCountSource min_source = DistinctCountSource::HLL) {
    const auto stats = Statistics(side);
    return stats && absl::c_all_of(keys, [&](idx_t key) {
             const auto distinct_count =
               MaxDistinctCount(KeyOf(join.conditions[key], side), *stats);
             return distinct_count && distinct_count->source >= min_source;
           });
  }

  bool RepeatsKeys(idx_t side, idx_t rows_per_key) {
    return Keys(side) <= Rows(side) / rows_per_key;
  }

  bool MayRepeatKeys(idx_t side, idx_t rows_per_key) {
    return RepeatsKeys(side, rows_per_key) || !HasCountedKeys(side);
  }

  idx_t MatchingOuterRows() {
    double selectivity = 1;
    for (auto& condition : join.conditions) {
      if (!condition.IsEquality()) {
        continue;
      }
      const auto outer = FindValueRange(0, condition.GetLHS());
      const auto inner =
        outer ? FindValueRange(1, condition.GetRHS()) : std::nullopt;
      if (!inner || outer->min >= outer->max) {
        continue;
      }
      const auto overlap =
        std::min(outer->max, inner->max) - std::max(outer->min, inner->min);
      selectivity = std::min(
        selectivity, std::max(overlap, 0.0) / (outer->max - outer->min));
    }
    return LossyNumericCast<idx_t>(
      std::ceil(static_cast<double>(Rows(0)) * selectivity));
  }

 private:
  std::optional<ValueRange> FindValueRange(idx_t side, const Expression& key) {
    if (key.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      return std::nullopt;
    }
    return RelationStatisticsHelper::FindValueRange(
      *join.children[side], downCast<BoundColumnRefExpression>(key).Binding(),
      context);
  }

  ClientContext& context;
  LogicalComparisonJoin& join;
  const std::vector<idx_t> keys;
  std::array<std::optional<RelationStats>, 2> statistics;
  std::array<bool, 2> extracted{};
};

namespace {

void ConvertToLeftJoin(ClientContext& context, LogicalComparisonJoin& join) {
  join.SetEstimatedCardinality(join.children[0]->EstimateCardinality(context));
  join.join_type = JoinType::LEFT;
}

std::unique_ptr<LogicalAggregate> GroupByJoinKeys(Binder& binder,
                                                  LogicalComparisonJoin& join) {
  auto result = std::make_unique<LogicalAggregate>(
    binder.GenerateTableIndex(), binder.GenerateTableIndex(),
    std::vector<std::unique_ptr<Expression>>());
  for (auto& condition : join.conditions) {
    if (!condition.IsEquality()) {
      continue;
    }
    auto& key = condition.RightReference();
    const ProjectionIndex group_idx(result->groups.size());
    auto group = std::make_unique<BoundColumnRefExpression>(
      key->GetReturnType(), ColumnBinding(result->group_index, group_idx));
    result->groups.push_back(std::exchange(key, std::move(group)));
  }
  return result;
}

std::unique_ptr<Expression> AddAggregate(
  ClientContext& context, LogicalAggregate& aggregate,
  const Identifier& function, std::unique_ptr<Expression> argument = nullptr) {
  std::vector<LogicalType> types;
  std::vector<std::unique_ptr<Expression>> arguments;
  if (argument) {
    types.push_back(argument->GetReturnType());
    arguments.push_back(std::move(argument));
  }
  const ColumnBinding binding(aggregate.aggregate_index,
                              ProjectionIndex(aggregate.expressions.size()));
  aggregate.expressions.push_back(FunctionBinder(context).BindAggregateFunction(
    GetBuiltinAggregateFunction(context, function, std::move(types)),
    std::move(arguments)));
  return std::make_unique<BoundColumnRefExpression>(
    aggregate.expressions.back()->GetReturnType(), binding);
}

std::unique_ptr<Expression> CompareWithBounds(ClientContext& context,
                                              LogicalAggregate& aggregate,
                                              const JoinCondition& condition) {
  const auto compare = [&](const Identifier& bound, ExpressionType comparison) {
    return BoundComparisonExpression::Create(
      comparison, condition.GetLHS().Copy(),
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
      auto differs = std::make_unique<BoundConjunctionExpression>(
        ExpressionType::CONJUNCTION_OR);
      for (auto& bound : {MinFun::Name, MaxFun::Name}) {
        differs->GetChildrenMutable().push_back(
          compare(bound, ExpressionType::COMPARE_NOTEQUAL));
      }
      return differs;
    }
  }
}

bool ReadsNullAsFalse(const Expression& expression, TableIndex mark_index) {
  if (expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    return downCast<BoundColumnRefExpression>(expression)
             .Binding()
             .table_index != mark_index;
  }
  if (expression.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
    auto& children =
      downCast<BoundOperatorExpression>(expression).GetChildren();
    if (children.size() == 2 &&
        children[0]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
        children[1]->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
      auto& otherwise =
        downCast<BoundConstantExpression>(*children[1]).GetValue();
      return !otherwise.IsNull() && otherwise.type() == LogicalType::BOOLEAN &&
             !BooleanValue::Get(otherwise);
    }
  }
  return !ExpressionIterator::AnyChild(
    expression, [&](const Expression& child) {
      return !ReadsNullAsFalse(child, mark_index);
    });
}

}  // namespace

SubqueryJoinOptimizer::SubqueryJoinOptimizer(
  Optimizer& optimizer, std::unique_ptr<LogicalOperator>& root)
  : optimizer(optimizer), root(root) {}

void SubqueryJoinOptimizer::Optimize() { VisitOperator(root); }

bool SubqueryJoinOptimizer::BoundsDecideInequality(ClientContext& context,
                                                   const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::VARCHAR:
      return StringType::GetCollation(type).empty() &&
             Settings::Get<DefaultCollationSetting>(context).empty();
    case LogicalTypeId::BLOB:
      return true;
    default:
      return TypeIsConstantSize(type.InternalType());
  }
}

bool SubqueryJoinOptimizer::ReadsAllRows(LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      return true;
    case LogicalOperatorType::LOGICAL_WINDOW:
      return absl::c_any_of(
        op.expressions, [&](const std::unique_ptr<Expression>& expr) {
          return !PhysicalStreamingWindow::IsStreamingFunction(
            optimizer.context, downCast<BoundWindowExpression>(*expr));
        });
    default:
      return false;
  }
}

void SubqueryJoinOptimizer::VisitChildren(LogicalOperator& op) {
  const auto parent_streams = streams_outer_rows;
  if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
    streams_outer_rows = true;
  } else if (ReadsAllRows(op)) {
    streams_outer_rows = in_recursive_step;
  }
  for (idx_t child_idx = 0; child_idx < op.children.size(); child_idx++) {
    const auto parent_in_step = in_recursive_step;
    const auto child_streams = streams_outer_rows;
    if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE &&
        child_idx == 1) {
      in_recursive_step = true;
      streams_outer_rows = true;
    } else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
               child_idx == 1 &&
               downCast<LogicalComparisonJoin>(op).join_type !=
                 JoinType::INNER) {
      streams_outer_rows = in_recursive_step;
    }
    RewriteChild(op, child_idx, [&](std::unique_ptr<LogicalOperator>& child) {
      VisitOperator(child);
    });
    in_recursive_step = parent_in_step;
    streams_outer_rows = child_streams;
  }
  streams_outer_rows = parent_streams;
}

void SubqueryJoinOptimizer::VisitOperator(
  std::unique_ptr<LogicalOperator>& op) {
  if (op->type == LogicalOperatorType::LOGICAL_PROJECTION &&
      op->children[0]->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(*op->children[0]);
    if (join.join_type == JoinType::MARK &&
        absl::c_all_of(op->expressions, [&](const auto& expression) {
          return ReadsNullAsFalse(*expression, join.mark_index);
        })) {
      null_is_false.insert(join.mark_index);
    }
  }
  VisitChildren(*op);
  if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return;
  }
  auto& join = downCast<LogicalComparisonJoin>(*op);
  if (join.conditions.empty()) {
    return;
  }
  optional_idx inequality;
  bool outer_can_throw = false;
  bool inner_can_throw = false;
  for (idx_t i = 0; i < join.conditions.size(); i++) {
    auto& condition = join.conditions[i];
    if (!condition.IsComparison() || condition.GetLHS().IsVolatile() ||
        condition.GetRHS().IsVolatile() ||
        (!condition.IsEquality() && inequality.IsValid())) {
      return;
    }
    if (!condition.IsEquality()) {
      inequality = i;
    }
    outer_can_throw |= condition.GetLHS().CanThrow();
    inner_can_throw |= condition.GetRHS().CanThrow();
  }
  if (join.join_type == JoinType::SEMI && RestrictBelowOuterJoin(op)) {
    return;
  }
  JoinEstimates estimates(optimizer.context, join);
  const bool has_keys = !inequality.IsValid() || join.conditions.size() > 1;
  const auto count_repeated_keys = [&](bool compares_every_row) {
    return inequality.IsValid() && !inner_can_throw &&
               !(outer_can_throw && compares_every_row)
             ? CountRepeatedKeys(join, join.conditions[inequality.GetIndex()],
                                 estimates)
             : optional_idx();
  };
  switch (join.join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
      if (inequality.IsValid() && has_keys && !outer_can_throw &&
          SearchesOuterPairs(join, join.conditions[inequality.GetIndex()],
                             estimates)) {
        SearchDistinctOuterKeys(op, inequality.GetIndex());
      } else if (const auto key_count = count_repeated_keys(!has_keys);
                 key_count.IsValid()) {
        auto group_count = key_count.GetIndex();
        if (has_keys && !outer_can_throw && ComparesTexts(join) &&
            HasSmallerOuterSide(join, estimates, true)) {
          const auto outer_keys = estimates.Keys(0);
          group_count = std::min(group_count, outer_keys);
          RestrictInnerSide(op, outer_keys);
        }
        ReduceInnerSide(join, join.conditions[inequality.GetIndex()],
                        group_count);
      }
      break;
    case JoinType::SINGLE:
      if (HasUniqueKeys(join)) {
        if (!EndsInWindow(*join.children[1]) ||
            !HasManyOuterRows(optimizer.context, join, 4)) {
          ConvertToLeftJoin(optimizer.context, join);
          RestrictGroupedSide(op);
        }
      } else if (has_keys && !outer_can_throw &&
                 HasSmallerOuterSide(join, estimates)) {
        RestrictInnerSide(op, estimates.Keys(0));
      }
      break;
    case JoinType::INNER:
    case JoinType::LEFT:
      RestrictGroupedSide(op);
      break;
    case JoinType::MARK: {
      const auto key_count = count_repeated_keys(true);
      const bool null_matters =
        !null_is_false.contains(join.mark_index) ||
        (inequality.IsValid() &&
         join.conditions[inequality.GetIndex()].GetComparisonType() ==
           ExpressionType::COMPARE_DISTINCT_FROM);
      if (null_matters && !IsNeverNull(join)) {
        RestrictByNullSafeKeys(op);
        break;
      }
      if (!key_count.IsValid() && !has_keys) {
        break;
      }
      if (inequality.IsValid() && has_keys && !outer_can_throw &&
          HasFewMatchingOuterRows(join, estimates) &&
          (IsRangeComparison(join.conditions[inequality.GetIndex()]) ||
           estimates.MatchingOuterRows() <=
             estimates.Keys(1) / MIN_KEYS_PER_HELD_KEY)) {
        SearchDistinctOuterKeys(op, inequality.GetIndex());
      } else if (key_count.IsValid()) {
        GroupInnerSide(op, inequality.GetIndex(), key_count.GetIndex());
      } else if (!outer_can_throw && HasSmallerOuterSide(join, estimates)) {
        RestrictInnerSide(op, estimates.Keys(0));
      }
      break;
    }
    default:
      break;
  }
}

bool SubqueryJoinOptimizer::RestrictBelowOuterJoin(
  std::unique_ptr<LogicalOperator>& op) {
  auto& semi_join = downCast<LogicalComparisonJoin>(*op);
  if (semi_join.children[0]->type != LogicalOperatorType::LOGICAL_ANY_JOIN ||
      semi_join.HasProjectionMap()) {
    return false;
  }
  auto& outer_join = downCast<LogicalAnyJoin>(*semi_join.children[0]);
  const bool keeps_left_rows = outer_join.join_type == JoinType::LEFT ||
                               outer_join.join_type == JoinType::MARK ||
                               outer_join.join_type == JoinType::SINGLE;
  if (!keeps_left_rows || outer_join.condition->IsVolatile()) {
    return false;
  }
  const auto left_bindings = outer_join.children[0]->GetColumnBindings();
  bool reads_left_only = true;
  for (auto& condition : semi_join.conditions) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      condition.GetLHS(), [&](const BoundColumnRefExpression& column) {
        reads_left_only = reads_left_only && absl::c_linear_search(
                                               left_bindings, column.Binding());
      });
  }
  if (!reads_left_only) {
    return false;
  }
  const auto left_rows =
    outer_join.children[0]->EstimateCardinality(optimizer.context);
  const auto result_rows = semi_join.EstimateCardinality(optimizer.context);
  auto result = std::move(semi_join.children[0]);
  semi_join.children[0] = std::move(result->children[0]);
  semi_join.SetEstimatedCardinality(std::min(left_rows, result_rows));
  result->children[0] = std::move(op);
  result->SetEstimatedCardinality(result_rows);
  op = std::move(result);
  RestrictBelowOuterJoin(op->children[0]);
  return true;
}

bool SubqueryJoinOptimizer::HasUniqueKeys(LogicalComparisonJoin& join) {
  std::vector<ColumnBinding> keys;
  for (auto& condition : join.conditions) {
    if (condition.IsEquality() && condition.GetRHS().GetExpressionType() ==
                                    ExpressionType::BOUND_COLUMN_REF) {
      keys.push_back(
        downCast<BoundColumnRefExpression>(condition.GetRHS()).Binding());
    }
  }
  return KeysAreUnique(*join.children[1], keys);
}

optional_ptr<LogicalOperator> SubqueryJoinOptimizer::RowSource(
  const LogicalOperator& op) {
  if (op.children.size() == 1) {
    return op.children[0].get();
  }
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return nullptr;
  }
  switch (downCast<LogicalComparisonJoin>(op).join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
      return op.children[0].get();
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      return op.children[1].get();
    default:
      return nullptr;
  }
}

bool SubqueryJoinOptimizer::HoldsFewKeys(ClientContext& context,
                                         LogicalComparisonJoin& join,
                                         idx_t side) {
  const idx_t grouped_side = 1 - side;
  auto groups = FindKeys(join, [&](const JoinCondition& condition) {
    return condition.IsEquality() && ReadsGroup(*join.children[grouped_side],
                                                KeyOf(condition, grouped_side));
  });
  if (groups.empty()) {
    return false;
  }
  JoinEstimates estimates(context, join, std::move(groups));
  return estimates.Keys(side) <=
         estimates.Groups(grouped_side) / MIN_KEYS_PER_HELD_KEY;
}

bool SubqueryJoinOptimizer::RepeatsKeys(ClientContext& context,
                                        LogicalComparisonJoin& join) {
  JoinEstimates estimates(context, join);
  return estimates.RepeatsKeys(0, MIN_OUTER_ROWS_PER_JOINED_KEY) &&
         !HasUniqueKeys(join) &&
         estimates.MayRepeatKeys(1, MIN_INNER_ROWS_PER_JOINED_KEY);
}

bool SubqueryJoinOptimizer::HasSmallerOuterSide(LogicalComparisonJoin& join,
                                                JoinEstimates& estimates,
                                                bool groups_inner_rows) {
  const auto inner_rows = estimates.RowsRead(1);
  const auto min_rows = groups_inner_rows || estimates.GroupsInnerRows()
                          ? MIN_RESTRICTED_GROUPED_ROWS
                          : MIN_RESTRICTED_ROWS;
  if (streams_outer_rows || inner_rows < min_rows ||
      estimates.Rows(0) > inner_rows ||
      estimates.Size(0, estimates.Rows(0)) > estimates.Size(1, inner_rows)) {
    return false;
  }
  std::reference_wrapper<LogicalOperator> outer = *join.children[0];
  while (outer.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
         outer.get().type == LogicalOperatorType::LOGICAL_FILTER) {
    outer = *outer.get().children[0];
  }
  if (outer.get().type == LogicalOperatorType::LOGICAL_CTE_REF &&
      HasExternalCTEReferences(*join.children[1])) {
    return false;
  }
  const auto outer_keys = std::min(estimates.Keys(0), estimates.RowsInRange(0));
  auto inner_keys = estimates.Keys(1);
  if (!groups_inner_rows && !estimates.HasCountedKeys(1)) {
    inner_keys = std::min(inner_keys, inner_rows / ROWS_PER_UNCOUNTED_KEY);
  }
  return outer_keys <= inner_keys / MIN_INNER_KEYS_PER_OUTER_KEY;
}

static bool MayBeEndless(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
         op.type == LogicalOperatorType::LOGICAL_CTE_REF ||
         (op.type == LogicalOperatorType::LOGICAL_GET &&
          !op.children.empty()) ||
         absl::c_any_of(op.children,
                        [](const auto& child) { return MayBeEndless(*child); });
}

bool SubqueryJoinOptimizer::HasFewMatchingOuterRows(LogicalComparisonJoin& join,
                                                    JoinEstimates& estimates) {
  const auto inner_rows = estimates.Rows(1);
  const auto outer_rows = estimates.Rows(0);
  if (streams_outer_rows &&
      (in_recursive_step || MayBeEndless(*join.children[0]) ||
       estimates.Size(0, outer_rows) >
         estimates.Size(1, inner_rows) / MIN_INNER_ROWS_PER_MATCHING_ROW)) {
    return false;
  }
  return inner_rows >= MIN_RESTRICTED_ROWS && outer_rows <= inner_rows &&
         estimates.Size(0, outer_rows) <= estimates.Size(1, inner_rows) &&
         outer_rows / MAX_OUTER_ROWS_PER_KEY <= estimates.Keys(0) &&
         estimates.MatchingOuterRows() <=
           inner_rows / MIN_INNER_ROWS_PER_MATCHING_ROW;
}

bool SubqueryJoinOptimizer::SearchesOuterPairs(LogicalComparisonJoin& join,
                                               const JoinCondition& inequality,
                                               JoinEstimates& estimates) {
  if (streams_outer_rows || HasUniqueKeys(join) ||
      estimates.HasCountedKeys(0, DistinctCountSource::MIN_MAX)) {
    return false;
  }
  const auto inner_rows = estimates.Rows(1);
  return IsRangeComparison(inequality)
           ? ComparesTexts(join) &&
               estimates.RowsInRange(0) <=
                 std::min(inner_rows, MAX_PAIRED_OUTER_ROWS)
           : join.join_type == JoinType::ANTI && estimates.Rows(0) < inner_rows;
}

bool SubqueryJoinOptimizer::IsNeverNull(LogicalComparisonJoin& join) {
  join.ResolveOperatorTypes();
  NotNullExpressionAnalyzer analyzer(optimizer.context, *root);
  return absl::c_all_of(join.conditions, [&](const JoinCondition& condition) {
    return condition.GetComparisonType() ==
             ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
           (analyzer.IsNotNull(*join.children[0], condition.GetLHS()) &&
            analyzer.IsNotNull(*join.children[1], condition.GetRHS()));
  });
}

optional_idx SubqueryJoinOptimizer::CountRepeatedKeys(
  LogicalComparisonJoin& join, const JoinCondition& inequality,
  JoinEstimates& estimates, bool only_known) {
  const bool filters_outer_rows =
    join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI;
  if (!BoundsDecideInequality(optimizer.context,
                              inequality.GetRHS().GetReturnType()) ||
      (filters_outer_rows && inequality.GetComparisonType() ==
                               ExpressionType::COMPARE_DISTINCT_FROM)) {
    return {};
  }
  if (join.conditions.size() == 1) {
    return 1;
  }
  if (filters_outer_rows) {
    const bool compares_range = IsRangeComparison(inequality);
    const auto repeats_keys = [&](idx_t side, idx_t rows_per_key) {
      return compares_range && !only_known
               ? estimates.MayRepeatKeys(side, rows_per_key)
               : estimates.RepeatsKeys(side, rows_per_key);
    };
    const auto outer_rows = estimates.Rows(0);
    const auto inner_rows = estimates.Rows(1);
    const bool outer_is_smaller =
      outer_rows < inner_rows &&
      estimates.Size(0, outer_rows) < estimates.Size(1, inner_rows);
    if (inner_rows < STANDARD_VECTOR_SIZE ||
        (!compares_range && !outer_is_smaller) || HasUniqueKeys(join) ||
        !repeats_keys(1, MIN_INNER_ROWS_PER_JOINED_KEY) ||
        !repeats_keys(0, MIN_OUTER_ROWS_PER_JOINED_KEY)) {
      return {};
    }
    return estimates.Keys(1);
  }
  const auto stats = estimates.Statistics(1);
  if (!stats || stats->cardinality < STANDARD_VECTOR_SIZE) {
    return {};
  }
  const auto key_count = estimates.CountKeys(1);
  if (!key_count) {
    return {};
  }
  return stats->cardinality / MIN_ROWS_PER_KEY >= *key_count
           ? optional_idx(*key_count)
           : optional_idx();
}

void SubqueryJoinOptimizer::ReduceInnerSide(LogicalComparisonJoin& join,
                                            JoinCondition& inequality,
                                            idx_t key_count) {
  auto aggregate = GroupByJoinKeys(optimizer.binder, join);
  auto compared = CompareWithBounds(optimizer.context, *aggregate, inequality);
  if (BoundComparisonExpression::IsComparison(*compared)) {
    auto& comparison = downCast<BoundFunctionExpression>(*compared);
    inequality.RightReference() =
      std::move(BoundComparisonExpression::RightMutable(comparison));
  } else {
    inequality = JoinCondition(std::move(compared));
  }
  aggregate->children.push_back(std::move(join.children[1]));
  aggregate->ResolveOperatorTypes();
  aggregate->SetEstimatedCardinality(key_count);
  join.children[1] = std::move(aggregate);
  join.right_projection_map.clear();
}

void SubqueryJoinOptimizer::GroupInnerSide(std::unique_ptr<LogicalOperator>& op,
                                           idx_t inequality, idx_t key_count) {
  auto& binder = optimizer.binder;
  auto& join = downCast<LogicalComparisonJoin>(*op);
  join.ResolveOperatorTypes();
  const auto outputs = join.GetColumnBindings();
  const auto output_types = join.types;
  const auto outer_is_dummy =
    join.children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN;

  auto aggregate = GroupByJoinKeys(binder, join);
  std::vector<std::unique_ptr<Expression>> found;
  found.push_back(CompareWithBounds(optimizer.context, *aggregate,
                                    join.conditions[inequality]));
  found.push_back(
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(false)));
  join.conditions.erase(join.conditions.begin() +
                        NumericCast<int64_t>(inequality));

  auto projection = std::make_unique<LogicalProjection>(
    binder.GenerateTableIndex(), std::vector<std::unique_ptr<Expression>>());
  ColumnBindingReplacer replacer;
  for (idx_t i = 0; i < outputs.size(); i++) {
    std::unique_ptr<Expression> column;
    if (outputs[i].table_index == join.mark_index) {
      auto marker = std::make_unique<BoundOperatorExpression>(
        ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN);
      marker->GetChildrenMutable() = std::move(found);
      column = std::move(marker);
    } else if (outer_is_dummy) {
      column =
        std::make_unique<BoundConstantExpression>(Value(output_types[i]));
    } else {
      column =
        std::make_unique<BoundColumnRefExpression>(output_types[i], outputs[i]);
    }
    replacer.replacement_bindings.emplace_back(
      outputs[i], ColumnBinding(projection->table_index, ProjectionIndex(i)));
    projection->expressions.push_back(std::move(column));
  }
  aggregate->children.push_back(std::move(join.children[1]));
  aggregate->ResolveOperatorTypes();
  aggregate->SetEstimatedCardinality(key_count);
  join.children[1] = std::move(aggregate);
  ConvertToLeftJoin(optimizer.context, join);
  join.left_projection_map.clear();
  join.right_projection_map.clear();
  if (op->has_estimated_cardinality) {
    projection->SetEstimatedCardinality(op->estimated_cardinality);
  }
  if (join.conditions.empty()) {
    op = LogicalCrossProduct::Create(std::move(join.children[0]),
                                     std::move(join.children[1]));
  }
  projection->children.push_back(std::move(op));
  projection->ResolveOperatorTypes();
  op = std::move(projection);
  replacer.stop_operator = op.get();
  replacer.VisitOperator(*root);
}

class SubqueryJoinOptimizer::OuterRows {
 public:
  OuterRows(SubqueryJoinOptimizer& parent, LogicalComparisonJoin& join)
    : parent(parent),
      binder(parent.optimizer.binder),
      outputs(join.GetColumnBindings()),
      columns(join.children[0]->GetColumnBindings()),
      rows(join.children[0]->EstimateCardinality(parent.optimizer.context)),
      result_rows(join.EstimateCardinality(parent.optimizer.context)),
      cte_index(binder.GenerateTableIndex()),
      names(AggregateRewriteHelper::GenerateColumnNames("__correlated_column",
                                                        columns.size())) {
    definition = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(),
                                                   std::move(join.children[0]));
    definition->ResolveOperatorTypes();
    definition->SetEstimatedCardinality(rows);
  }

  std::unique_ptr<LogicalOperator> Read(ColumnBindingReplacer& replacer) {
    auto ref = std::make_unique<LogicalCTERef>(
      binder.GenerateTableIndex(), cte_index, definition->types, names);
    ref->SetEstimatedCardinality(rows);
    replacer.AddReplacements(columns, ref->GetColumnBindings());
    return ref;
  }

  std::unique_ptr<LogicalAggregate> ReadDistinct(
    std::vector<std::unique_ptr<Expression>> keys, idx_t key_count) {
    ColumnBindingReplacer replacer;
    auto input = Read(replacer);
    auto result = std::make_unique<LogicalAggregate>(
      binder.GenerateTableIndex(), binder.GenerateTableIndex(),
      std::vector<std::unique_ptr<Expression>>());
    GroupingSet all_groups;
    for (auto& key : keys) {
      replacer.VisitExpression(&key);
      all_groups.insert(ProjectionIndex(result->groups.size()));
      result->groups.push_back(std::move(key));
    }
    result->grouping_sets.push_back(std::move(all_groups));
    result->children.push_back(std::move(input));
    result->ResolveOperatorTypes();
    result->SetEstimatedCardinality(key_count);
    return result;
  }

  idx_t Count() const { return rows; }

  void Attach(std::unique_ptr<LogicalOperator>& op) {
    auto result = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(),
                                                    std::move(op));
    result->SetEstimatedCardinality(result_rows);
    op = std::make_unique<LogicalMaterializedCTE>(
      Identifier(absl::StrCat("__correlated_rows_", cte_index.index)),
      cte_index, columns.size(), std::move(definition), std::move(result),
      CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
    op->SetEstimatedCardinality(result_rows);
    ColumnBindingReplacer replacer;
    replacer.AddReplacements(outputs, op->GetColumnBindings());
    replacer.stop_operator = op.get();
    replacer.VisitOperator(*parent.root);
  }

 private:
  SubqueryJoinOptimizer& parent;
  Binder& binder;
  const std::vector<ColumnBinding> outputs;
  const std::vector<ColumnBinding> columns;
  const idx_t rows;
  const idx_t result_rows;
  const TableIndex cte_index;
  const std::vector<Identifier> names;
  std::unique_ptr<LogicalProjection> definition;
};

static std::unique_ptr<Expression> KeyReference(
  const LogicalAggregate& aggregate, idx_t group) {
  return std::make_unique<BoundColumnRefExpression>(
    aggregate.groups[group]->GetReturnType(),
    ColumnBinding(aggregate.group_index, ProjectionIndex(group)));
}

std::vector<ExpressionType> SubqueryJoinOptimizer::ComparisonsOfKeys(
  LogicalComparisonJoin& join) {
  NotNullExpressionAnalyzer analyzer(optimizer.context, *root);
  std::vector<ExpressionType> result;
  for (auto& condition : join.conditions) {
    const bool is_equal =
      condition.GetComparisonType() ==
        ExpressionType::COMPARE_NOT_DISTINCT_FROM &&
      (analyzer.IsNotNull(*join.children[1], condition.GetRHS()) ||
       analyzer.IsNotNull(*join.children[0], condition.GetLHS()));
    result.push_back(is_equal ? ExpressionType::COMPARE_EQUAL
                              : condition.GetComparisonType());
  }
  return result;
}

void SubqueryJoinOptimizer::RestrictByNullSafeKeys(
  std::unique_ptr<LogicalOperator>& op) {
  auto& join = downCast<LogicalComparisonJoin>(*op);
  const auto is_key = [](const JoinCondition& condition) {
    return IsKey(condition, true);
  };
  if (absl::c_none_of(join.conditions, is_key) ||
      absl::c_any_of(join.conditions, [&](const JoinCondition& condition) {
        return is_key(condition) && condition.GetLHS().CanThrow();
      })) {
    return;
  }
  JoinEstimates estimates(optimizer.context, join, true);
  if (HasSmallerOuterSide(join, estimates)) {
    RestrictInnerSide(op, estimates.Keys(0), true);
  }
}

void SubqueryJoinOptimizer::RestrictGroupedSide(
  std::unique_ptr<LogicalOperator>& op) {
  auto& join = downCast<LogicalComparisonJoin>(*op);
  const JoinEstimates estimates(optimizer.context, join);
  if (!estimates.GroupsInnerRows() || estimates.Size(0, estimates.Rows(0)) <=
                                        estimates.Size(1, estimates.Rows(1))) {
    return;
  }
  const auto aggregate = FindGroupedKeys(join, true).aggregate;
  if (!aggregate) {
    return;
  }
  const bool only_lists_keys =
    aggregate->expressions.empty() &&
    join.conditions.size() >= aggregate->groups.size();
  if (!only_lists_keys) {
    RestrictByNullSafeKeys(op);
  }
}

SubqueryJoinOptimizer::GroupedKeys SubqueryJoinOptimizer::FindGroupedKeys(
  LogicalComparisonJoin& join, bool only_null_safe_keys) {
  GroupedKeys result;
  for (auto& condition : join.conditions) {
    if (IsKey(condition, only_null_safe_keys)) {
      result.keys.push_back(condition.GetRHS().Copy());
    }
  }
  std::reference_wrapper<LogicalOperator> op = *join.children[1];
  while (true) {
    optional_ptr<LogicalAggregate> aggregate;
    if (op.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      aggregate = downCast<LogicalAggregate>(op.get());
    }
    if (aggregate ? aggregate->grouping_sets.size() > 1
                  : op.get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
      return GroupedKeys();
    }
    for (auto& key : result.keys) {
      if (key->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
        return GroupedKeys();
      }
      const auto binding = downCast<BoundColumnRefExpression>(*key).Binding();
      if (aggregate && binding.table_index != aggregate->group_index) {
        return GroupedKeys();
      }
      key = (aggregate ? aggregate->groups
                       : op.get().expressions)[binding.column_index]
              ->Copy();
      if (key->IsVolatile()) {
        return GroupedKeys();
      }
    }
    if (aggregate) {
      result.aggregate = aggregate;
      return result;
    }
    op = *op.get().children[0];
  }
}

void SubqueryJoinOptimizer::RestrictInnerSide(
  std::unique_ptr<LogicalOperator>& op, idx_t key_count,
  bool only_null_safe_keys) {
  auto& join = downCast<LogicalComparisonJoin>(*op);
  const auto comparisons = ComparisonsOfKeys(join);
  auto grouped = FindGroupedKeys(join, only_null_safe_keys);
  OuterRows outer(*this, join);
  ColumnBindingReplacer row_replacer;
  join.children[0] = outer.Read(row_replacer);

  std::vector<std::unique_ptr<Expression>> keys;
  for (auto& condition : join.conditions) {
    if (IsKey(condition, only_null_safe_keys)) {
      keys.push_back(condition.GetLHS().Copy());
    }
    row_replacer.VisitExpression(&condition.LeftReference());
  }
  std::unique_ptr<LogicalOperator> key_input;
  if (key_count <= outer.Count() / 2) {
    auto distinct_keys = outer.ReadDistinct(std::move(keys), key_count);
    for (idx_t i = 0; i < distinct_keys->groups.size(); i++) {
      keys.push_back(KeyReference(*distinct_keys, i));
    }
    key_input = std::move(distinct_keys);
  } else {
    ColumnBindingReplacer key_replacer;
    key_input = outer.Read(key_replacer);
    for (auto& key : keys) {
      key_replacer.VisitExpression(&key);
    }
  }
  auto restricted = std::make_unique<LogicalComparisonJoin>(JoinType::SEMI);
  idx_t key_index = 0;
  for (idx_t i = 0; i < join.conditions.size(); i++) {
    auto& condition = join.conditions[i];
    if (IsKey(condition, only_null_safe_keys)) {
      auto inner_key = grouped.aggregate ? std::move(grouped.keys[key_index])
                                         : condition.GetRHS().Copy();
      restricted->conditions.emplace_back(
        std::move(inner_key), std::move(keys[key_index++]), comparisons[i]);
    }
  }
  auto& inner =
    grouped.aggregate ? grouped.aggregate->children[0] : join.children[1];
  const auto restricted_rows =
    grouped.aggregate ? inner->EstimateCardinality(optimizer.context) /
                          MIN_INNER_KEYS_PER_OUTER_KEY
                      : key_count;
  restricted->children.push_back(std::move(inner));
  restricted->children.push_back(std::move(key_input));
  restricted->SetEstimatedCardinality(restricted_rows);
  inner = std::move(restricted);
  outer.Attach(op);
}

void SubqueryJoinOptimizer::SearchDistinctOuterKeys(
  std::unique_ptr<LogicalOperator>& op, idx_t inequality) {
  auto& join = downCast<LogicalComparisonJoin>(*op);
  const auto comparisons = ComparisonsOfKeys(join);
  OuterRows outer(*this, join);
  ColumnBindingReplacer row_replacer;
  join.children[0] = outer.Read(row_replacer);

  std::vector<std::unique_ptr<Expression>> keys;
  for (auto& condition : join.conditions) {
    keys.push_back(condition.GetLHS().Copy());
  }
  auto distinct_keys = outer.ReadDistinct(std::move(keys), outer.Count() / 2);
  auto found = std::make_unique<LogicalComparisonJoin>(JoinType::SEMI);
  std::vector<JoinCondition> conditions;
  for (idx_t i = 0; i < join.conditions.size(); i++) {
    auto& condition = join.conditions[i];
    found->conditions.emplace_back(KeyReference(*distinct_keys, i),
                                   std::move(condition.RightReference()),
                                   comparisons[i]);
    row_replacer.VisitExpression(&condition.LeftReference());
    conditions.emplace_back(std::move(condition.LeftReference()),
                            KeyReference(*distinct_keys, i),
                            ExpressionType::COMPARE_NOT_DISTINCT_FROM);
  }
  found->children.push_back(std::move(distinct_keys));
  found->children.push_back(std::move(join.children[1]));
  found->SetEstimatedCardinality(outer.Count() / 4);
  JoinEstimates estimates(optimizer.context, *found);
  if (const auto key_count = CountRepeatedKeys(
        *found, found->conditions[inequality], estimates, true);
      key_count.IsValid()) {
    ReduceInnerSide(*found, found->conditions[inequality],
                    key_count.GetIndex());
  }
  join.conditions = std::move(conditions);
  join.mark_types.clear();
  join.children[1] = std::move(found);
  outer.Attach(op);
}

}  // namespace duckdb
