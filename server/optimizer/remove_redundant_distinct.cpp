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

#include "server/optimizer/remove_redundant_distinct.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/unique_keys.hpp"

namespace duckdb {
namespace {

using expressions_t = std::span<const std::unique_ptr<Expression>>;

bool SkipsNull(const BoundAggregateFunction& function) {
  static constexpr std::array<std::string_view, 3> NAMES = {"avg", "count",
                                                            "sum"};
  return absl::c_linear_search(NAMES, function.GetPrimaryName());
}

bool ArgumentsAreUnique(LogicalOperator& input, const expressions_t groups,
                        const expressions_t arguments,
                        const BoundAggregateFunction& function) {
  std::vector<ColumnBinding> keys;
  keys.reserve(groups.size() + arguments.size());
  for (const auto& group : groups) {
    AddKeyColumns(*group, keys);
  }
  std::vector<ColumnBinding> without_null;
  for (const auto& argument : arguments) {
    AddKeyColumns(*argument, keys);
    if (const auto column = KeyColumn(*argument);
        column && SkipsNull(function)) {
      without_null.push_back(*column);
    }
  }
  return KeysAreUnique(input, std::move(keys), true, std::move(without_null));
}

bool ReturnsOnlyValue(const Expression& expression) {
  const auto& aggregate = downCast<BoundAggregateExpression>(expression);
  return aggregate.Function().HasSingleValueIdentity() &&
         !aggregate.GetFilter() &&
         aggregate.StateExportMode() == AggregateStateExportMode::NONE;
}

bool GroupsAreRows(LogicalAggregate& aggr) {
  if (!aggr.GroupsOnce() || aggr.groups.empty() ||
      !absl::c_all_of(aggr.expressions,
                      [](const std::unique_ptr<Expression>& aggregate) {
                        return ReturnsOnlyValue(*aggregate);
                      })) {
    return false;
  }
  std::vector<ColumnBinding> keys;
  keys.reserve(aggr.groups.size());
  for (const auto& group : aggr.groups) {
    AddKeyColumns(*group, keys);
  }
  return KeysAreUnique(*aggr.children[0], std::move(keys), true);
}

std::unique_ptr<LogicalOperator> ProjectRows(
  LogicalAggregate& aggr, column_binding_map_t<ColumnBinding>& moved) {
  auto columns = std::move(aggr.groups);
  columns.reserve(columns.size() + aggr.expressions.size());
  for (auto i : ProjectionIndex::GetIndexes(aggr.expressions.size())) {
    moved.emplace(ColumnBinding(aggr.aggregate_index, i),
                  ColumnBinding(aggr.group_index,
                                ProjectionIndex(columns.size())));
    columns.push_back(
      std::move(downCast<BoundAggregateExpression>(*aggr.expressions[i])
                  .GetChildrenMutable()[0]));
  }
  auto projection =
    std::make_unique<LogicalProjection>(aggr.group_index, std::move(columns));
  projection->children.push_back(std::move(aggr.children[0]));
  projection->CopyEstimateFrom(aggr);
  projection->ResolveOperatorTypes();
  return projection;
}

void Visit(std::unique_ptr<LogicalOperator>& op,
           column_binding_map_t<ColumnBinding>& moved) {
  StackDepth::Check();
  for (auto& child : op->children) {
    Visit(child, moved);
  }
  RebindColumns(*op, moved);
  if (op->type == LogicalOperatorType::LOGICAL_WINDOW) {
    for (auto& expression : op->expressions) {
      auto& window = downCast<BoundWindowExpression>(*expression);
      if (window.Distinct() &&
          ArgumentsAreUnique(*op->children[0], window.Partitions(),
                             window.GetChildren(),
                             *window.AggregateFunction())) {
        window.DistinctMutable() = false;
      }
    }
    return;
  }
  if (op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return;
  }
  auto& aggr = downCast<LogicalAggregate>(*op);
  for (auto& expression : aggr.expressions) {
    auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    if (aggregate.IsDistinct() &&
        ArgumentsAreUnique(*aggr.children[0],
                           aggr.GroupsOnce() ? expressions_t(aggr.groups)
                                             : expressions_t(),
                           aggregate.GetChildren(), aggregate.Function())) {
      aggregate.GetAggregateTypeMutable() = AggregateType::NON_DISTINCT;
    }
  }
  if (GroupsAreRows(aggr)) {
    op = ProjectRows(aggr, moved);
  }
}

}  // namespace

void RemoveRedundantDistinct(std::unique_ptr<LogicalOperator>& plan) {
  column_binding_map_t<ColumnBinding> moved;
  Visit(plan, moved);
}

}  // namespace duckdb
