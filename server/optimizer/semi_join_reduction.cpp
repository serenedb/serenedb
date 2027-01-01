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

#include "server/optimizer/semi_join_reduction.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <functional>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/relation_statistics/extractor.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/repeatability.hpp"

namespace duckdb {
namespace {

using Tables = irs::containers::FlatHashSet<TableIndex>;

struct RowsPerKey {
  double compared;
  double replaced;
};

constexpr double kMinMatchesPerRow = 2;
constexpr RowsPerKey kMinPerKeyRange{.compared = 0, .replaced = 8};
constexpr RowsPerKey kMinPerKeyNotEqual{.compared = 2, .replaced = 32};
constexpr double kMinComparisons = 64 * STANDARD_VECTOR_SIZE;
constexpr std::string_view kBounds[] = {"min", "max"};

bool IsUnequal(const JoinCondition& condition) {
  return !condition.IsEquality();
}

void StopAtFirstMatch(LogicalComparisonJoin& join) {
  if (join.join_type != JoinType::MARK && join.join_type != JoinType::SEMI &&
      join.join_type != JoinType::ANTI) {
    return;
  }
  Tables read;
  for (const auto& condition : join.conditions) {
    if (!condition.IsComparison()) {
      return;
    }
    LogicalJoin::GetExpressionBindings(condition.GetRHS(), read);
  }
  std::vector<std::reference_wrapper<LogicalOperator>> path;
  std::reference_wrapper<LogicalOperator> current = *join.children[1];
  while (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    path.push_back(current);
    read.clear();
    for (const auto& expression : current.get().expressions) {
      if (expression->IsVolatile()) {
        return;
      }
      LogicalJoin::GetExpressionBindings(*expression, read);
    }
    current = *current.get().children[0];
  }
  if (current.get().type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return;
  }
  auto& pairs = downCast<LogicalComparisonJoin>(current.get());
  if (pairs.join_type != JoinType::INNER || pairs.HasProjectionMap() ||
      !pairs.has_estimated_cardinality ||
      absl::c_count_if(pairs.conditions, IsUnequal) > 1) {
    return;
  }
  if (absl::c_any_of(pairs.children, [](const auto& child) {
        return HasThrowingExpressions(*child);
      })) {
    return;
  }
  const auto kept = absl::c_find_if(pairs.children, [&](const auto& child) {
    Tables given;
    LogicalJoin::GetTableReferences(*child, given);
    return child->has_estimated_cardinality &&
           absl::c_all_of(
             read, [&](const auto table) { return given.contains(table); });
  });
  if (kept == pairs.children.end() ||
      static_cast<double>(pairs.estimated_cardinality) <
        kMinMatchesPerRow *
          static_cast<double>((*kept)->estimated_cardinality)) {
    return;
  }
  if (kept != pairs.children.begin()) {
    std::swap(pairs.children[0], pairs.children[1]);
    for (auto& condition : pairs.conditions) {
      if (condition.IsComparison()) {
        condition.Swap();
      }
    }
  }
  pairs.join_type = JoinType::SEMI;
  const auto rows = pairs.children[0]->estimated_cardinality;
  pairs.SetEstimatedCardinality(rows);
  for (auto& projection : path) {
    projection.get().SetEstimatedCardinality(rows);
  }
}

std::span<const std::string_view> DecidingAggregates(
  const JoinCondition& condition) {
  if (!condition.IsComparison()) {
    return {};
  }
  const auto& type = condition.GetRHS().GetReturnType();
  if (type.IsNested() || type.id() == LogicalTypeId::VARIANT ||
      (type.id() == LogicalTypeId::VARCHAR &&
       !StringType::GetCollation(type).empty())) {
    return {};
  }
  switch (condition.GetComparisonType()) {
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return std::span{kBounds}.last(1);
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return std::span{kBounds}.first(1);
    case ExpressionType::COMPARE_NOTEQUAL:
      return kBounds;
    default:
      return {};
  }
}

std::optional<double> CountKeys(const LogicalComparisonJoin& join,
                                const RelationStats& stats) {
  double keys = 1;
  for (const auto& condition : join.conditions) {
    if (IsUnequal(condition)) {
      continue;
    }
    const auto& key = condition.GetRHS();
    if (key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
      return std::nullopt;
    }
    const auto column =
      stats.GetColumnStats(downCast<BoundColumnRefExpression>(key).Binding());
    if (!column ||
        column->distinct_count.source == DistinctCountSource::CARDINALITY) {
      return std::nullopt;
    }
    keys *= static_cast<double>(
      std::max<idx_t>(column->distinct_count.distinct_count, 1));
  }
  return std::min(keys,
                  static_cast<double>(std::max<idx_t>(stats.cardinality, 1)));
}

}  // namespace

void SemiJoinReduction::VisitOperator(std::unique_ptr<LogicalOperator>& op) {
  if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(*op);
    StopAtFirstMatch(join);
    KeepDecidingRows(join);
  }
  VisitOperatorChildren(*op);
}

void SemiJoinReduction::KeepDecidingRows(LogicalComparisonJoin& join) {
  if ((join.join_type != JoinType::SEMI && join.join_type != JoinType::ANTI) ||
      absl::c_count_if(join.conditions, IsUnequal) != 1 ||
      !join.children[0]->has_estimated_cardinality) {
    return;
  }
  auto& decider = *absl::c_find_if(join.conditions, IsUnequal);
  const auto names = DecidingAggregates(decider);
  const bool is_range = names.size() == 1;
  if (names.empty() || (!is_range && join.conditions.size() == 1)) {
    return;
  }
  if (HasThrowingExpressions(*join.children[1]) ||
      absl::c_any_of(join.conditions, [](const JoinCondition& condition) {
        return condition.IsComparison() && condition.GetRHS().CanThrow();
      })) {
    return;
  }
  RelationStatsExtractor extractor(optimizer.context);
  const auto stats = extractor.Extract(*join.children[1]);
  const auto keys = stats ? CountKeys(join, *stats) : std::nullopt;
  if (!keys) {
    return;
  }
  const RowsPerKey per_key{
    .compared =
      static_cast<double>(join.children[0]->estimated_cardinality) / *keys,
    .replaced = static_cast<double>(stats->cardinality) / *keys};
  const auto& needed = is_range ? kMinPerKeyRange : kMinPerKeyNotEqual;
  if (per_key.compared < needed.compared ||
      per_key.replaced < needed.replaced ||
      per_key.compared * per_key.replaced * *keys < kMinComparisons) {
    return;
  }

  const auto type = decider.GetRHS().GetReturnType();
  std::vector<std::unique_ptr<Expression>> aggregates;
  for (const auto name : names) {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(decider.GetRHS().Copy());
    aggregates.push_back(
      BindBuiltinAggregate(optimizer.context, name, std::move(arguments)));
    if (aggregates.back()->GetReturnType() != type) {
      return;
    }
  }
  const auto group_index = optimizer.binder.GenerateTableIndex();
  const auto aggregate_index = optimizer.binder.GenerateTableIndex();
  auto kept = std::make_unique<LogicalAggregate>(group_index, aggregate_index,
                                                 std::move(aggregates));
  for (auto& condition : join.conditions) {
    if (IsUnequal(condition)) {
      continue;
    }
    auto key = std::make_unique<BoundColumnRefExpression>(
      condition.GetRHS().GetReturnType(),
      ColumnBinding(group_index, ProjectionIndex(kept->groups.size())));
    kept->groups.push_back(std::move(condition.RightReference()));
    condition = JoinCondition(std::move(condition.LeftReference()),
                              std::move(key), condition.GetComparisonType());
  }
  const auto kept_value = [&](const idx_t index) {
    return std::make_unique<BoundColumnRefExpression>(
      type, ColumnBinding(aggregate_index, ProjectionIndex(index)));
  };
  const auto comparison = decider.GetComparisonType();
  if (is_range) {
    decider = JoinCondition(std::move(decider.LeftReference()), kept_value(0),
                            comparison);
  } else {
    auto differs = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR);
    for (idx_t i = 0; i < names.size(); i++) {
      differs->GetChildrenMutable().push_back(BoundComparisonExpression::Create(
        comparison, decider.GetLHS().Copy(), kept_value(i)));
    }
    decider = JoinCondition(std::move(differs));
  }
  const bool has_keys = !kept->groups.empty();
  kept->children.push_back(std::move(join.children[1]));
  kept->ResolveOperatorTypes();
  kept->SetEstimatedCardinality(static_cast<idx_t>(*keys));
  join.children[1] = std::move(kept);
  if (!has_keys) {
    auto has_value =
      std::make_unique<LogicalFilter>(std::make_unique<BoundOperatorExpression>(
        ExpressionType::OPERATOR_IS_NOT_NULL, kept_value(0)));
    has_value->PutOnTopOf(std::move(join.children[1]));
    join.children[1] = std::move(has_value);
  }
}

}  // namespace duckdb
