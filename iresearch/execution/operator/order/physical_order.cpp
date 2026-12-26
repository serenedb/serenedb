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

#include "iresearch/execution/operator/order/physical_order.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sorting/sort.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalOrder::PhysicalOrder(PhysicalPlan& physical_plan,
                             ClientContext& context,
                             const std::vector<LogicalType>& input_types,
                             std::vector<LogicalType> types,
                             std::vector<BoundOrderByNode> orders,
                             std::vector<idx_t> projections,
                             idx_t estimated_cardinality, bool is_index_sort_p)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::ORDER_BY,
                     std::move(types), estimated_cardinality),
    orders(std::move(orders)),
    projections(std::move(projections)),
    is_index_sort(is_index_sort_p),
    sort(context, this->orders, input_types, this->projections, is_index_sort) {
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class OrderGlobalSinkState : public GlobalSinkState {
 public:
  OrderGlobalSinkState(const PhysicalOrder& op, ClientContext& context)
    : sort(op.sort), state(sort.GetGlobalSinkState(context)) {}

 public:
  const Sort& sort;
  std::unique_ptr<GlobalSinkState> state;
};

class OrderLocalSinkState : public LocalSinkState {
 public:
  OrderLocalSinkState() {}

 public:
  std::unique_ptr<LocalSinkState> state;
};

std::unique_ptr<LocalSinkState> PhysicalOrder::GetLocalSinkState(
  ExecutionContext&) const {
  return std::make_unique<OrderLocalSinkState>();
}

std::unique_ptr<GlobalSinkState> PhysicalOrder::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<OrderGlobalSinkState>(*this, context);
}

SinkResultType PhysicalOrder::Sink(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSinkInput& input) const {
  auto& gstate = downCast<OrderGlobalSinkState>(input.global_state);
  auto& lstate = downCast<OrderLocalSinkState>(input.local_state);
  if (!lstate.state) {
    lstate.state = gstate.sort.GetLocalSinkState(context);
  }
  OperatorSinkInput sort_input{*gstate.state, *lstate.state,
                               input.interrupt_state};
  return gstate.sort.Sink(context, chunk, sort_input);
}

SinkCombineResultType PhysicalOrder::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<OrderGlobalSinkState>(input.global_state);
  auto& lstate = downCast<OrderLocalSinkState>(input.local_state);
  if (!lstate.state) {
    return SinkCombineResultType::FINISHED;
  }
  OperatorSinkCombineInput sort_input{*gstate.state, *lstate.state,
                                      input.interrupt_state};
  return gstate.sort.Combine(context, sort_input);
}

SinkFinalizeType PhysicalOrder::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<OrderGlobalSinkState>(input.global_state);
  OperatorSinkFinalizeInput sort_input{*gstate.state, input.interrupt_state};
  return gstate.sort.Finalize(context, sort_input);
}

ProgressData PhysicalOrder::GetSinkProgress(
  ClientContext& context, GlobalSinkState& gstate_p,
  const ProgressData source_progress) const {
  auto& gstate = downCast<OrderGlobalSinkState>(gstate_p);
  return gstate.sort.GetSinkProgress(context, *gstate.state, source_progress);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class OrderGlobalSourceState : public GlobalSourceState {
 public:
  explicit OrderGlobalSourceState(ClientContext& context,
                                  OrderGlobalSinkState& sink)
    : sort(sink.sort), state(sort.GetGlobalSourceState(context, *sink.state)) {}

 public:
  idx_t MaxThreads() override { return state->MaxThreads(); }

 public:
  const Sort& sort;
  std::unique_ptr<GlobalSourceState> state;
};

class OrderLocalSourceState : public LocalSourceState {
 public:
  explicit OrderLocalSourceState(ExecutionContext& context,
                                 OrderGlobalSourceState& gstate)
    : state(gstate.sort.GetLocalSourceState(context, *gstate.state)) {}

 public:
  std::unique_ptr<LocalSourceState> state;
};

std::unique_ptr<LocalSourceState> PhysicalOrder::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<OrderGlobalSourceState>(gstate_p);
  return std::make_unique<OrderLocalSourceState>(context, gstate);
}

std::unique_ptr<GlobalSourceState> PhysicalOrder::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<OrderGlobalSourceState>(
    context, downCast<OrderGlobalSinkState>(*sink_state));
}

SourceResultType PhysicalOrder::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate = downCast<OrderGlobalSourceState>(input.global_state);
  auto& lstate = downCast<OrderLocalSourceState>(input.local_state);
  OperatorSourceInput sort_input{*gstate.state, *lstate.state,
                                 input.interrupt_state};
  return gstate.sort.GetData(context, chunk, sort_input);
}

OperatorPartitionData PhysicalOrder::GetPartitionData(
  ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate_p,
  LocalSourceState& lstate_p,
  const OperatorPartitionInfo& partition_info) const {
  auto& gstate = downCast<OrderGlobalSourceState>(gstate_p);
  auto& lstate = downCast<OrderLocalSourceState>(lstate_p);
  if (partition_info.RequiresPartitionColumns()) {
    throw InternalException(
      "PhysicalOrder::GetPartitionData: partition columns not supported");
  }
  return gstate.sort.GetPartitionData(context, chunk, *gstate.state,
                                      *lstate.state, partition_info);
}

ProgressData PhysicalOrder::GetProgress(ClientContext& context,
                                        GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<OrderGlobalSourceState>(gstate_p);
  return gstate.sort.GetProgress(context, *gstate.state);
}

InsertionOrderPreservingMap<std::string> PhysicalOrder::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["__order_by__"] = absl::StrJoin(
    orders, "\n", [](std::string* out, const BoundOrderByNode& order) {
      absl::StrAppend(out, order.expression->ToString(), " ",
                      order.type == OrderType::DESCENDING ? "DESC" : "ASC");
    });
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
