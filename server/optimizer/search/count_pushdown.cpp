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
#include <memory>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/column_id.hpp"
#include "server/execution/aggregate/group_pruning.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/optimizer/search/plan_index.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/projection.hpp"

namespace sdb::optimizer {
namespace {

bool CountsRows(const std::unique_ptr<duckdb::Expression>& expr) {
  const auto& aggregate =
    irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr);
  return aggregate.Function().GetName() == duckdb::CountStarFun::Name &&
         aggregate.GetReturnType() == duckdb::LogicalType::BIGINT &&
         aggregate.GetChildren().empty() && !aggregate.GetFilter();
}

bool IsVolatile(const std::unique_ptr<duckdb::Expression>& expr) {
  return expr->IsVolatile();
}

std::unique_ptr<duckdb::Expression> CountAt(duckdb::ColumnBinding binding) {
  return std::make_unique<duckdb::BoundColumnRefExpression>(
    duckdb::Identifier{connector::kValueCountName}, duckdb::LogicalType::BIGINT,
    binding);
}

bool IsOneToOne(const std::unique_ptr<duckdb::Expression>& expr) {
  const auto* input = duckdb::CMUtils::GetWrappedInput(*expr).get();
  return (input ? *input : *expr).GetExpressionType() ==
         duckdb::ExpressionType::BOUND_COLUMN_REF;
}

bool OnlyCounts(const duckdb::LogicalAggregate& aggregate) {
  const auto& limit = aggregate.group_limit;
  return !aggregate.expressions.empty() && !limit.limit.IsValid() &&
         !limit.filter &&
         duckdb::GroupedAggregateData::CanLimitGroups(
           aggregate.groups, aggregate.expressions, aggregate.grouping_sets,
           !aggregate.grouping_functions.empty()) &&
         absl::c_all_of(aggregate.expressions, CountsRows) &&
         absl::c_none_of(aggregate.groups, IsVolatile);
}

std::optional<irs::ScanColumn> OnlyText(duckdb::LogicalGet& get) {
  const auto* bind = SearchBindOf(get);
  if (!bind || bind->HasPushdowns() || get.extra_info.sample_options ||
      !get.FiltersBeforeLimit()) {
    return std::nullopt;
  }
  get.ResolveOperatorTypes();
  if (get.types.size() != 1) {
    return std::nullopt;
  }
  const auto& column = get.GetColumnIds()[get.projection_ids.empty()
                                            ? 0
                                            : get.projection_ids[0].GetIndex()];
  if (column.IsVirtualColumn() || column.HasChildren()) {
    return std::nullopt;
  }
  const auto& columns = bind->columns;
  const auto stored = column.GetPrimaryIndex();
  if (columns.types[stored].InternalType() != duckdb::PhysicalType::VARCHAR ||
      !bind->relation.Stores(columns.ids[stored])) {
    return std::nullopt;
  }
  return columns.Output(stored);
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
                 duckdb::LogicalOperator* having) {
  auto& below = *aggregate.children[0];
  const bool projects =
    below.type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION;
  auto& source = projects ? *below.children[0] : below;
  if (!OnlyCounts(aggregate) ||
      source.type != duckdb::LogicalOperatorType::LOGICAL_GET ||
      (projects && absl::c_any_of(below.expressions, IsVolatile))) {
    return;
  }
  auto& get = irs::utils::downCast<duckdb::LogicalGet>(source);
  const auto text = OnlyText(get);
  if (!text) {
    return;
  }
  const bool one_to_one =
    !text->Derived() && aggregate.groups.size() == 1 &&
    IsOneToOne(aggregate.groups[0]) &&
    (!projects || absl::c_all_of(below.expressions, IsOneToOne));
  PlanIndex index{below};
  auto& scan = *index.Scan(get.table_index);
  scan.Bind().value_counts = {
    .active = true,
    .limit = one_to_one ? aggregate.group_limit.largest : 0,
    .minimum =
      one_to_one && having ? LeastCount(*having, aggregate.aggregate_index) : 0,
  };
  const auto column =
    scan.Append(connector::kValueCountId, duckdb::LogicalType::BIGINT,
                connector::kValueCountName);
  duckdb::ColumnBinding count{get.table_index,
                              duckdb::ProjectionIndex{column.get_column}};
  if (projects) {
    below.expressions.push_back(CountAt(count));
    count = {below.GetTableIndex().front(),
             duckdb::ProjectionIndex{below.expressions.size() - 1}};
  }
  for (auto& expr : aggregate.expressions) {
    auto counted = duckdb::CountFunctionBase::AddCounts(CountAt(count));
    counted->SetAlias(expr->GetAlias());
    expr = std::move(counted);
  }
  aggregate.ResolveOperatorTypes();
}

}  // namespace
}  // namespace sdb::optimizer

void duckdb::PushdownCounts(duckdb::LogicalOperator& plan) {
  if (plan.type == LogicalOperatorType::LOGICAL_EXPLAIN &&
      irs::utils::downCast<LogicalExplain>(plan).explain_type ==
        ExplainType::EXPLAIN_SQL) {
    return;
  }
  const bool filters = plan.type == LogicalOperatorType::LOGICAL_FILTER;
  auto* below = filters ? plan.children[0].get() : &plan;
  if (filters && below->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    below = below->children[0].get();
  }
  if (below->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    sdb::optimizer::CountInScan(irs::utils::downCast<LogicalAggregate>(*below),
                                filters ? &plan : nullptr);
  }
  for (auto& child : plan.children) {
    PushdownCounts(*child);
  }
}
