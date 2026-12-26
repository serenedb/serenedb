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

#include <iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp>
#include <iresearch/function/aggregate/distributive_function_utils.hpp>
#include <iresearch/function/aggregate/distributive_functions.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/planner/expression/bound_aggregate_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/operator/logical_aggregate.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <memory>
#include <vector>

#include "connector/column_id.h"
#include "connector/optimizer/plan_index.h"
#include "connector/scan/scan_bind.h"

namespace sdb::optimizer {
namespace {

using Expressions = std::vector<std::unique_ptr<duckdb::Expression>>;

bool AnyVolatile(const Expressions& expressions) {
  return absl::c_any_of(expressions,
                        [](const auto& expr) { return expr->IsVolatile(); });
}

bool CountsRows(const std::unique_ptr<duckdb::Expression>& expr) {
  const auto& aggregate = expr->Cast<duckdb::BoundAggregateExpression>();
  return aggregate.Function().GetName() == duckdb::CountStarFun::Name &&
         aggregate.GetReturnType() == duckdb::LogicalType::BIGINT &&
         !aggregate.GetFilter();
}

bool ReadsOneText(duckdb::LogicalGet& get) {
  const auto* bind = SearchBindOf(get);
  if (!bind || bind->HasPushdowns() || get.extra_info.sample_options ||
      !get.FiltersBeforeLimit()) {
    return false;
  }
  get.ResolveOperatorTypes();
  if (get.types.size() != 1 ||
      get.types[0].InternalType() != duckdb::PhysicalType::VARCHAR) {
    return false;
  }
  const auto& column = get.GetColumnIds()[get.projection_ids.empty()
                                            ? 0
                                            : get.projection_ids[0].GetIndex()];
  return !column.IsVirtualColumn() && !column.HasChildren() &&
         bind->relation.Stores(bind->columns.ids[column.GetPrimaryIndex()]);
}

void CountInScan(duckdb::LogicalAggregate& aggregate) {
  if (aggregate.expressions.empty() || aggregate.group_limit.limit.IsValid() ||
      aggregate.group_limit.filter ||
      !duckdb::GroupedAggregateData::CanLimitGroups(
        aggregate.groups, aggregate.expressions, aggregate.grouping_sets,
        !aggregate.grouping_functions.empty()) ||
      !absl::c_all_of(aggregate.expressions, CountsRows) ||
      AnyVolatile(aggregate.groups)) {
    return;
  }
  auto* source = aggregate.children[0].get();
  auto anchor = duckdb::TableIndex{};
  if (source->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    if (AnyVolatile(source->expressions)) {
      return;
    }
    anchor = source->Cast<duckdb::LogicalProjection>().table_index;
    source = source->children[0].get();
  }
  if (source->type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    return;
  }
  auto& get = source->Cast<duckdb::LogicalGet>();
  if (!ReadsOneText(get)) {
    return;
  }
  PlanIndex index{*aggregate.children[0]};
  auto& scan = *index.Scan(get.table_index);
  const auto type = duckdb::LogicalType::BIGINT;
  const auto column =
    scan.Append(connector::kValueCountId, type, connector::kValueCountName);
  scan.Bind().value_counts.active = true;
  const auto count = index.Expose(
    source == aggregate.children[0].get() ? get.table_index : anchor, scan,
    column.get_column, connector::kValueCountName, type);
  for (auto& expr : aggregate.expressions) {
    auto counted = duckdb::CountFunctionBase::AddCounts(
      std::make_unique<duckdb::BoundColumnRefExpression>(
        duckdb::Identifier{connector::kValueCountName}, type, count));
    counted->SetAlias(expr->GetAlias());
    expr = std::move(counted);
  }
}

}  // namespace
}  // namespace sdb::optimizer

void duckdb::PushdownCounts(duckdb::LogicalOperator& plan) {
  if (plan.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    sdb::optimizer::CountInScan(plan.Cast<LogicalAggregate>());
  }
  for (auto& child : plan.children) {
    PushdownCounts(*child);
  }
}
