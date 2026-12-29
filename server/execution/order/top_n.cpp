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

#include "server/execution/order/top_n.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/sort/key_boundary.hpp"
#include "server/execution/sort/keyed_rows.hpp"
#include "server/execution/sort/known_rows.hpp"
#include "server/execution/sort/top_n_rows.hpp"

namespace duckdb {

PhysicalTopN::PhysicalTopN(PhysicalPlan& physical_plan,
                           std::vector<LogicalType> types,
                           std::vector<BoundOrderByNode> orders, idx_t limit,
                           idx_t offset,
                           std::shared_ptr<DynamicFilterData> dynamic_filter_p,
                           idx_t estimated_cardinality,
                           std::vector<idx_t> projections_p)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::TOP_N,
                     std::move(types), estimated_cardinality),
    orders(std::move(orders)),
    limit(limit),
    offset(offset),
    dynamic_filter(std::move(dynamic_filter_p)),
    projections(std::move(projections_p)) {}

PhysicalTopN::~PhysicalTopN() = default;

class TopNGlobalSinkState : public GlobalSinkState {
 public:
  explicit TopNGlobalSinkState(const PhysicalTopN& op)
    : columns(op.orders, op.children[0].get().types, op.projections,
              irs::KeyedRows::Texts::Whole),
      boundary(columns.OrderTypes()[0], columns.OrderModifiers()[0],
               op.dynamic_filter),
      known(op.limit + op.offset, boundary) {}

  const irs::KeyedRows columns;
  SortKeyBoundary boundary;
  irs::KnownRows known;
  irs::TopNMerge merge;
  std::unique_ptr<irs::TopNRows> top;
  std::vector<sel_t> order;
};

class TopNLocalSinkState : public LocalSinkState, public BoundKeeper {
 public:
  TopNLocalSinkState(ClientContext& context, const PhysicalTopN& op,
                     TopNGlobalSinkState& gstate)
    : allocator(BufferAllocator::Get(context)),
      executor(context),
      filter(allocator, gstate.columns.OrderTypes(),
             gstate.columns.OrderModifiers()) {
    for (const auto& order : op.orders) {
      executor.AddExpression(*order.expression);
    }
    orders.Initialize(allocator, gstate.columns.OrderTypes());
    if (op.limit != 0) {
      D_ASSERT(op.limit + op.offset <= STANDARD_VECTOR_SIZE);
      top = std::make_unique<irs::TopNRows>(
        allocator, gstate.columns, irs::TopNRows::Texts::Copied,
        TaskScheduler::QueryThreads(context), gstate.known);
    }
  }

  void Tighten() override {
    if (top) {
      top->Tighten();
    }
  }

  Allocator& allocator;
  ExpressionExecutor executor;
  DataChunk orders;
  SortKeyBoundaryFilter filter;
  SelectionVector sel{STANDARD_VECTOR_SIZE};
  std::unique_ptr<irs::TopNRows> top;
};

std::unique_ptr<LocalSinkState> PhysicalTopN::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<TopNLocalSinkState>(
    context.client, *this, downCast<TopNGlobalSinkState>(*sink_state));
}

std::unique_ptr<GlobalSinkState> PhysicalTopN::GetGlobalSinkState(
  ClientContext&) const {
  return std::make_unique<TopNGlobalSinkState>(*this);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalTopN::Sink(ExecutionContext& context, DataChunk& chunk,
                                  OperatorSinkInput& input) const {
  auto& gstate = downCast<TopNGlobalSinkState>(input.global_state);
  auto& lstate = downCast<TopNLocalSinkState>(input.local_state);
  if (!lstate.top) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  auto& orders = lstate.orders;
  orders.Reset();
  lstate.executor.Execute(chunk, orders);
  if (lstate.filter.Slice(gstate.boundary, orders, chunk, lstate.sel)) {
    lstate.top->Add(chunk, orders);
    context.bound_keeper = lstate;
  }
  return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalTopN::Combine(
  ExecutionContext&, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<TopNGlobalSinkState>(input.global_state);
  auto& lstate = downCast<TopNLocalSinkState>(input.local_state);
  if (lstate.top) {
    gstate.merge.Add(std::move(lstate.top));
  }
  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalTopN::Finalize(
  Pipeline&, Event&, ClientContext&, OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<TopNGlobalSinkState>(input.global_state);
  gstate.top = gstate.merge.Take();
  if (gstate.top) {
    gstate.order = gstate.top->Sort();
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class TopNGlobalSourceState : public GlobalSourceState {
 public:
  bool finished = false;
};

std::unique_ptr<GlobalSourceState> PhysicalTopN::GetGlobalSourceState(
  ClientContext&) const {
  return std::make_unique<TopNGlobalSourceState>();
}

ProgressData PhysicalTopN::GetProgress(ClientContext&,
                                       GlobalSourceState&) const {
  return ProgressData{1.0, 1.0, false};
}

SourceResultType PhysicalTopN::GetDataInternal(
  ExecutionContext&, DataChunk& chunk, OperatorSourceInput& input) const {
  auto& sink = downCast<TopNGlobalSinkState>(*sink_state);
  auto& gstate = downCast<TopNGlobalSourceState>(input.global_state);
  if (gstate.finished || sink.order.size() <= offset) {
    return SourceResultType::FINISHED;
  }
  const auto count = sink.order.size() - offset;
  const SelectionVector sel(sink.order.data() + offset, count);
  const auto& output = sink.columns.Output();
  for (idx_t i = 0; i < output.size(); i++) {
    chunk.data[i].Slice(sink.top->Rows().data[output[i]], sel, count);
  }
  chunk.SetCardinalityUnsafe(count);
  gstate.finished = true;
  return SourceResultType::HAVE_MORE_OUTPUT;
}

OperatorPartitionData PhysicalTopN::GetPartitionData(
  ExecutionContext&, DataChunk&, GlobalSourceState&, LocalSourceState&,
  const OperatorPartitionInfo& partition_info) const {
  if (partition_info.RequiresPartitionColumns()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "PhysicalTopN::GetPartitionData: partition columns not supported"));
  }
  return OperatorPartitionData(0);
}

void PhysicalTopN::TopNParamsToString(
  InsertionOrderPreservingMap<std::string>& result, idx_t limit, idx_t offset,
  std::span<const OrderParam> order_params) {
  result["Top"] = absl::StrCat(limit);
  if (offset > 0) {
    result["Offset"] = absl::StrCat(offset);
  }
  result["Order By"] = absl::StrJoin(
    order_params, "\n", [](std::string* out, const OrderParam& order) {
      absl::StrAppend(out, order.expression, " ",
                      order.type == OrderType::DESCENDING ? "DESC" : "ASC");
    });
}

void PhysicalTopN::TopNParamsToString(
  InsertionOrderPreservingMap<std::string>& result, idx_t limit, idx_t offset,
  std::span<const BoundOrderByNode> orders) {
  std::vector<OrderParam> order_params;
  order_params.reserve(orders.size());
  for (auto& order : orders) {
    order_params.push_back({order.expression->ToString(), order.type});
  }
  TopNParamsToString(result, limit, offset, order_params);
}

InsertionOrderPreservingMap<std::string> PhysicalTopN::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  TopNParamsToString(result, limit, offset, orders);
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
