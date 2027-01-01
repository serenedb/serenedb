////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/aggregate/object.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

AggregateObject::AggregateObject(BoundAggregateFunction function,
                                 FunctionData* bind_data, idx_t child_count,
                                 idx_t payload_size, AggregateType aggr_type,
                                 PhysicalType return_type,
                                 optional_ptr<const Expression> filter)
  : function(std::move(function)),
    bind_data_wrapper(
      bind_data ? std::make_shared<FunctionDataWrapper>(bind_data->Copy())
                : nullptr),
    child_count(child_count),
    payload_size(payload_size),
    aggr_type(aggr_type),
    return_type(return_type),
    filter(filter) {}

AggregateObject::AggregateObject(BoundAggregateExpression& aggr)
  : AggregateObject(
      aggr.Function(), aggr.BindInfoMutable().get(), aggr.GetChildren().size(),
      AlignValue(aggr.Function().GetStateSize(aggr.BindInfoMutable().get())),
      aggr.GetAggregateType(), aggr.GetReturnType().InternalType(),
      aggr.GetFilter().get()) {}

AggregateObject::AggregateObject(const BoundWindowExpression& window)
  : AggregateObject(
      *window.AggregateFunction(), window.BindInfo().get(),
      window.GetChildren().size(),
      AlignValue(
        window.AggregateFunction()->GetStateSize(window.BindInfo().get())),
      window.Distinct() ? AggregateType::DISTINCT : AggregateType::NON_DISTINCT,
      window.GetReturnType().InternalType(), window.Filter().get()) {}

bool AggregateObject::AnyDependsOnOrder(
  std::span<const std::unique_ptr<Expression>> aggregates) {
  return absl::c_any_of(
    aggregates, [](const std::unique_ptr<Expression>& expr) {
      return downCast<BoundAggregateExpression>(*expr)
               .Function()
               .GetOrderDependent() == AggregateOrderDependent::ORDER_DEPENDENT;
    });
}

OperatorPartitionInfo AggregateObject::RequiredPartitionInfo(
  std::span<const std::unique_ptr<Expression>> aggregates) {
  const auto needs_order =
    absl::c_any_of(aggregates, [](const std::unique_ptr<Expression>& expr) {
      return downCast<BoundAggregateExpression>(*expr).Function().NeedsOrder();
    });
  return needs_order ? OperatorPartitionInfo::InOrder()
                     : OperatorPartitionInfo::NoPartitionInfo();
}

std::vector<column_t> AggregateObject::BindPayload(
  std::span<const std::unique_ptr<Expression>> aggregates) {
  std::vector<column_t> columns;
  for (const auto& aggregate : aggregates) {
    for (const auto& child :
         downCast<BoundAggregateExpression>(*aggregate).GetChildren()) {
      columns.push_back(downCast<BoundReferenceExpression>(*child).Index());
    }
  }
  for (const auto& aggregate : aggregates) {
    const auto& filter =
      downCast<BoundAggregateExpression>(*aggregate).GetFilter();
    if (filter) {
      auto& column = downCast<BoundReferenceExpression>(*filter).IndexMutable();
      columns.push_back(std::exchange(column, columns.size()));
    }
  }
  return columns;
}

std::vector<AggregateObject> AggregateObject::CreateAggregateObjects(
  std::span<BoundAggregateExpression* const> bindings) {
  std::vector<AggregateObject> aggregates;
  aggregates.reserve(bindings.size());
  for (auto& binding : bindings) {
    aggregates.emplace_back(binding);
  }
  return aggregates;
}

AggregateFilterData::AggregateFilterData(
  ClientContext& context, const Expression& filter_expr,
  std::span<const LogicalType> payload_types)
  : filter_executor(context, &filter_expr), true_sel(STANDARD_VECTOR_SIZE) {
  if (payload_types.empty()) {
    return;
  }
  filtered_payload.Initialize(Allocator::Get(context), payload_types);
}

idx_t AggregateFilterData::ApplyFilter(DataChunk& payload) {
  filtered_payload.Reset();

  auto count = filter_executor.SelectExpression(payload, true_sel);
  filtered_payload.Slice(payload, true_sel, count);
  return count;
}

void AggregateFilterDataSet::Initialize(
  ClientContext& context, std::span<const AggregateObject> aggregates,
  std::span<const LogicalType> payload_types) {
  bool has_filters = false;
  for (auto& aggregate : aggregates) {
    if (aggregate.filter) {
      has_filters = true;
      break;
    }
  }
  if (!has_filters) {
    // no filters: nothing to do
    return;
  }
  filter_data.reserve(aggregates.size());
  for (auto& aggregate : aggregates) {
    Add(context, aggregate.filter, payload_types);
  }
}

void AggregateFilterDataSet::Add(ClientContext& context,
                                 optional_ptr<const Expression> filter,
                                 std::span<const LogicalType> payload_types) {
  filter_data.push_back(filter ? std::make_unique<AggregateFilterData>(
                                   context, *filter, payload_types)
                               : nullptr);
}

AggregateFilterData& AggregateFilterDataSet::GetFilterData(idx_t aggr_idx) {
  D_ASSERT(aggr_idx < filter_data.size());
  D_ASSERT(filter_data[aggr_idx]);
  return *filter_data[aggr_idx];
}

}  // namespace duckdb
