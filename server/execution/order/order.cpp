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

#include "server/execution/order/order.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/order/top_n.hpp"
#include "server/execution/sort/sort.hpp"

namespace duckdb {

PhysicalOrder::PhysicalOrder(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::span<const LogicalType> input_types, std::vector<LogicalType> types,
  std::vector<BoundOrderByNode> orders, std::vector<idx_t> projections,
  std::optional<SortTop> top, idx_t estimated_cardinality)
  : PhysicalOperator(
      physical_plan,
      top ? PhysicalOperatorType::TOP_N : PhysicalOperatorType::ORDER_BY,
      std::move(types), estimated_cardinality),
    orders(std::move(orders)),
    projections(std::move(projections)),
    sort(context, this->orders, input_types, this->projections,
         std::move(top)) {}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
std::unique_ptr<LocalSinkState> PhysicalOrder::GetLocalSinkState(
  ExecutionContext& context) const {
  return sort.GetLocalSinkState(context);
}

std::unique_ptr<GlobalSinkState> PhysicalOrder::GetGlobalSinkState(
  ClientContext& context) const {
  return sort.GetGlobalSinkState(context, estimated_cardinality);
}

SinkResultType PhysicalOrder::Sink(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSinkInput& input) const {
  return sort.Sink(context, chunk, input);
}

SinkCombineResultType PhysicalOrder::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  return sort.Combine(context, input);
}

SinkFinalizeType PhysicalOrder::Finalize(
  Pipeline&, Event&, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  return sort.Finalize(context, input);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
std::unique_ptr<LocalSourceState> PhysicalOrder::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  auto lstate = sort.GetLocalSourceState(context, gstate);
  if (context.pipeline->GetScheduledThreads() == optional_idx(1)) {
    sort.ReadAhead(context.client, gstate, *lstate);
  }
  return lstate;
}

std::unique_ptr<GlobalSourceState> PhysicalOrder::GetGlobalSourceState(
  ClientContext& context) const {
  return sort.GetGlobalSourceState(context, *sink_state);
}

std::unique_ptr<GlobalSourceState> PhysicalOrder::GetGlobalSourceState(
  ClientContext& context, const OperatorPartitionInfo& partition_info) const {
  return sort.GetBatchedSourceState(*sink_state,
                                    partition_info.preferred_batch_size);
}

SourceResultType PhysicalOrder::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  return sort.GetData(context, chunk, input);
}

OperatorPartitionData PhysicalOrder::GetPartitionData(
  ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
  LocalSourceState& lstate, const OperatorPartitionInfo& partition_info) const {
  if (partition_info.RequiresPartitionColumns()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "PhysicalOrder::GetPartitionData: partition columns not supported"));
  }
  return sort.GetPartitionData(context, chunk, gstate, lstate, partition_info);
}

ProgressData PhysicalOrder::GetProgress(ClientContext& context,
                                        GlobalSourceState& gstate) const {
  return sort.GetProgress(context, gstate);
}

ProgressData PhysicalOrder::GetSinkProgress(
  ClientContext&, GlobalSinkState& gstate,
  const ProgressData source_progress) const {
  return sort.GetSinkProgress(gstate, source_progress);
}

InsertionOrderPreservingMap<std::string> PhysicalOrder::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  if (const auto& top = sort.Top()) {
    PhysicalTopN::TopNParamsToString(result, top->limit, top->offset, orders);
  } else {
    result["__order_by__"] = absl::StrJoin(
      orders, "\n", [](std::string* out, const BoundOrderByNode& order) {
        absl::StrAppend(out, order.expression->ToString(), " ",
                        order.type == OrderType::DESCENDING ? "DESC" : "ASC");
      });
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
