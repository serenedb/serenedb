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

#include <absl/algorithm/container.h>

#include "connector/search_filter_builder.hpp"
#include "iresearch/optimizer/filter_pullup.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool ReadsOnlyGroups(
  const Expression& filter,
  const column_binding_map_t<ProjectionIndex>& groups) {
  bool reads_group = false;
  bool reads_other = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    filter, [&](const BoundColumnRefExpression& colref) {
      (groups.contains(colref.Binding()) ? reads_group : reads_other) = true;
    });
  return reads_group && !reads_other;
}

std::unique_ptr<LogicalOperator> FilterPullup::PullupAggregate(
  std::unique_ptr<LogicalOperator> op) {
  auto& aggregate = downCast<LogicalAggregate>(*op);
  column_binding_map_t<ProjectionIndex> groups;
  for (auto group_idx : ProjectionIndex::GetIndexes(aggregate.groups.size())) {
    auto& group = *aggregate.groups[group_idx];
    if (group.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
        absl::c_all_of(aggregate.grouping_sets, [&](const GroupingSet& set) {
          return set.contains(group_idx);
        })) {
      groups.emplace(downCast<BoundColumnRefExpression>(group).Binding(),
                     group_idx);
    }
  }
  const auto is_volatile = [](const std::unique_ptr<Expression>& expr) {
    return expr->IsVolatile();
  };
  if (!can_pullup || groups.empty() ||
      absl::c_any_of(aggregate.groups, is_volatile) ||
      absl::c_any_of(aggregate.expressions, is_volatile)) {
    return FinishPullup(std::move(op));
  }
  RewriteChild(*op, 0);
  const bool can_fail = absl::c_any_of(
    filters_expr_pullup, [](const std::unique_ptr<Expression>& filter) {
      return filter->CanThrow();
    });
  std::vector<std::unique_ptr<Expression>> kept;
  std::vector<std::unique_ptr<Expression>> pulled;
  for (auto& filter : filters_expr_pullup) {
    if (can_fail || filter->IsVolatile() || !ReadsOnlyGroups(*filter, groups) ||
        sdb::connector::ContainsIndexOnlyPredicate(*filter)) {
      kept.push_back(std::move(filter));
      continue;
    }
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      filter,
      [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>&) {
        colref.BindingMutable() =
          ColumnBinding(aggregate.group_index, groups.at(colref.Binding()));
      });
    pulled.push_back(std::move(filter));
  }
  filters_expr_pullup = std::move(pulled);
  if (!kept.empty()) {
    op->children[0] = GeneratePullupFilter(std::move(op->children[0]), kept);
  }
  return op;
}

}  // namespace duckdb
