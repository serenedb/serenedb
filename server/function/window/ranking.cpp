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

#include "server/function/window/ranking.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

// If the argument order is prefix of the partition ordering, then we can just
// use the partition ordering. A prefix is not sufficient for peers because peer
// boundaries use all of the ordering keys.
static bool PartitionOrderSuffices(ClientContext& client,
                                   const BoundWindowExpression& wexpr,
                                   WindowOrderIndex::Use use) {
  const auto& orders = wexpr.OrderBy();
  const auto& arg_orders = wexpr.ArgOrders();
  return Settings::Get<EnableOptimizerSetting>(client) &&
         BoundWindowExpression::GetSharedOrders(orders, arg_orders) ==
           arg_orders.size() &&
         (use != WindowOrderIndex::Use::RANK_PEERS ||
          arg_orders.size() == orders.size());
}

WindowRankingGlobalState::WindowRankingGlobalState(
  ClientContext& client, const WindowExecutor& executor,
  const idx_t payload_count, const ValidityMask& partition_mask,
  const ValidityMask& order_mask, WindowOrderIndex::Use use)
  : WindowExecutorGlobalState(client, executor, payload_count, partition_mask,
                              order_mask),
    use_framing(!executor.arg_order_idx.empty()) {
  if (use_framing && !PartitionOrderSuffices(client, executor.wexpr, use)) {
    // "The ROW_NUMBER function can be computed by disambiguating duplicate
    // elements based on their position in the input data, such that two
    // elements never compare as equal."
    arg_order = std::make_unique<WindowOrderIndex>(
      client, executor.wexpr.ArgOrders(), executor.arg_order_idx, payload_count,
      use);
  }
}

WindowRankingLocalState::WindowRankingLocalState(
  ExecutionContext& context, const WindowRankingGlobalState& gstate)
  : WindowExecutorLocalState(context, gstate) {
  if (gstate.arg_order) {
    local_order.emplace(context, *gstate.arg_order);
  }
}

void WindowRankingLocalState::Sinker(ExecutionContext& context,
                                     DataChunk& sink_chunk,
                                     DataChunk& coll_chunk, idx_t input_idx,
                                     OperatorSinkInput& sink) {
  auto& local_order =
    downCast<WindowRankingLocalState>(sink.local_state).local_order;
  if (local_order) {
    local_order->Sink(context, sink_chunk, input_idx, nullptr, 0,
                      sink.interrupt_state);
  }
}

void WindowRankingLocalState::Finalizer(ExecutionContext& context,
                                        CollectionPtr collection,
                                        OperatorSinkInput& sink) {
  auto& arg_order =
    downCast<WindowRankingGlobalState>(sink.global_state).arg_order;
  if (arg_order) {
    arg_order->Build(context, sink.interrupt_state);
  }
}

void WindowRankingExecutor::RequireBound(WindowBoundsSet& required,
                                         const BoundWindowExpression& wexpr,
                                         WindowBounds bound) {
  if (!wexpr.ArgOrders().empty() &&
      (bound == PARTITION_BEGIN || bound == PARTITION_END)) {
    // Secondary orders need to know where the frame is
    required.insert(FRAME_BEGIN);
    required.insert(FRAME_END);
  } else {
    required.insert(bound);
  }
}

void WindowRankingExecutor::GetSharing(WindowExecutor& executor,
                                       WindowSharedExpressions& shared) {
  const auto& wexpr = executor.wexpr;
  for (auto& child : wexpr.GetChildren()) {
    executor.child_idx.emplace_back(shared.RegisterEvaluate(child));
  }
  for (const auto& order : wexpr.ArgOrders()) {
    executor.arg_order_idx.emplace_back(shared.RegisterSink(order.expression));
  }
}

std::unique_ptr<LocalSinkState> WindowRankingExecutor::GetLocal(
  ExecutionContext& context, const GlobalSinkState& gstate) {
  return std::make_unique<WindowRankingLocalState>(
    context, downCast<WindowRankingGlobalState>(gstate));
}

}  // namespace duckdb
