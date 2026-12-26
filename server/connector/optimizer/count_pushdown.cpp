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

#include <algorithm>
#include <cstdint>
#include <iresearch/execution/group_pruning.hpp>
#include <iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp>
#include <iresearch/function/aggregate/distributive_function_utils.hpp>
#include <iresearch/function/aggregate/distributive_functions.hpp>
#include <iresearch/function/scalar/compressed_materialization_utils.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/planner/expression/bound_aggregate_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/operator/logical_aggregate.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <vector>

#include "connector/column_id.hpp"
#include "connector/optimizer/plan_index.hpp"
#include "connector/scan/scan_bind.hpp"

namespace sdb::optimizer {
namespace {

using Expressions = std::vector<std::unique_ptr<duckdb::Expression>>;

bool AnyVolatile(const Expressions& expressions) {
  return absl::c_any_of(expressions,
                        [](const auto& expr) { return expr->IsVolatile(); });
}

bool CountsRows(const std::unique_ptr<duckdb::Expression>& expr) {
  const auto& aggregate =
    irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr);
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

bool OneToOne(const duckdb::Expression& group) {
  const auto* input = duckdb::CMUtils::GetWrappedInput(group).get();
  return (input ? *input : group).GetExpressionType() ==
         duckdb::ExpressionType::BOUND_COLUMN_REF;
}

uint64_t LeastCount(duckdb::LogicalOperator& having,
                    duckdb::TableIndex counts) {
  constexpr duckdb::PrunedValue kCount{duckdb::PrunedAmount::COUNT,
                                       duckdb::PhysicalType::INT64};
  const PlanIndex index{having};
  int64_t least = 0;
  for (const auto& expr : having.expressions) {
    if (!duckdb::BoundComparisonExpression::IsComparison(*expr)) {
      continue;
    }
    const auto& comparison =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*expr);
    auto type = duckdb::ExpressionType::INVALID;
    const auto constant =
      duckdb::ExpressionFilter::TryGetColumnConstantComparison(comparison,
                                                               type);
    if (!constant || constant->GetValue().IsNull()) {
      continue;
    }
    const auto& left = duckdb::BoundComparisonExpression::Left(comparison);
    const auto& column =
      &left == constant.get()
        ? duckdb::BoundComparisonExpression::Right(comparison)
        : left;
    const auto source = index.Walk(
      irs::utils::downCast<duckdb::BoundColumnRefExpression>(column).Binding());
    if (!source.stop_expr && source.binding.table_index == counts) {
      least =
        std::max(least, kCount.Minimum(type, constant->GetValue()).value_or(0));
    }
  }
  return static_cast<uint64_t>(least);
}

void CountInScan(duckdb::LogicalAggregate& aggregate,
                 duckdb::LogicalOperator& having) {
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
  bool one_to_one =
    aggregate.groups.size() == 1 && OneToOne(*aggregate.groups[0]);
  if (source->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    if (AnyVolatile(source->expressions)) {
      return;
    }
    one_to_one = one_to_one && absl::c_all_of(source->expressions, [](auto& e) {
                   return OneToOne(*e);
                 });
    anchor =
      irs::utils::downCast<duckdb::LogicalProjection>(*source).table_index;
    source = source->children[0].get();
  }
  if (source->type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    return;
  }
  auto& get = irs::utils::downCast<duckdb::LogicalGet>(*source);
  if (!ReadsOneText(get)) {
    return;
  }
  PlanIndex index{*aggregate.children[0]};
  auto& scan = *index.Scan(get.table_index);
  const auto type = duckdb::LogicalType::BIGINT;
  const auto column =
    scan.Append(connector::kValueCountId, type, connector::kValueCountName);
  scan.Bind().value_counts = {
    .active = true,
    .limit = one_to_one ? aggregate.group_limit.ranked : 0,
    .minimum = one_to_one ? LeastCount(having, aggregate.aggregate_index) : 0,
  };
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
  auto* below = &plan;
  if (plan.type == LogicalOperatorType::LOGICAL_FILTER) {
    below = plan.children[0].get();
    if (below->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      below = below->children[0].get();
    }
  }
  if (below->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    sdb::optimizer::CountInScan(irs::utils::downCast<LogicalAggregate>(*below),
                                plan);
  }
  for (auto& child : plan.children) {
    PushdownCounts(*child);
  }
}
