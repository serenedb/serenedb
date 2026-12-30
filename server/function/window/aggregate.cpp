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

#include "server/function/window/aggregate.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window/aggregation_mode.hpp"
#include "server/function/window/aggregator/constant.hpp"
#include "server/function/window/aggregator/count.hpp"
#include "server/function/window/aggregator/custom.hpp"
#include "server/function/window/aggregator/distinct.hpp"
#include "server/function/window/aggregator/naive.hpp"
#include "server/function/window/aggregator/segment_tree.hpp"
#include "server/function/window/aggregator/sliding.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression/window_bounds.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowAggregateExecutor
//===--------------------------------------------------------------------===//
class WindowAggregateExecutorGlobalState : public WindowExecutorGlobalState {
 public:
  WindowAggregateExecutorGlobalState(ClientContext& client,
                                     const WindowAggregateExecutor& executor,
                                     const idx_t payload_count,
                                     const ValidityMask& partition_mask,
                                     const ValidityMask& order_mask);

  // aggregate global state
  std::unique_ptr<GlobalSinkState> gsink;

  // the filter reference expression.
  const Expression* filter_ref;
};

static BoundWindowExpression& SimplifyWindowedAggregate(
  BoundWindowExpression& wexpr, ClientContext& context) {
  // Remove redundant/irrelevant modifiers (they can be serious performance
  // cliffs)
  if (wexpr.AggregateFunction() &&
      Settings::Get<EnableOptimizerSetting>(context)) {
    const auto& aggr = wexpr.AggregateFunction();
    auto& arg_orders = wexpr.ArgOrdersMutable();
    if (aggr->GetDistinctDependent() !=
        AggregateDistinctDependent::DISTINCT_DEPENDENT) {
      wexpr.DistinctMutable() = false;
    }
    if (aggr->GetOrderDependent() != AggregateOrderDependent::ORDER_DEPENDENT) {
      arg_orders.clear();
    } else if (!wexpr.Distinct()) {
      // If the argument order is prefix of the partition ordering,
      // then we can just use the partition ordering.
      if (BoundWindowExpression::GetSharedOrders(wexpr.OrderBy(), arg_orders) ==
          arg_orders.size()) {
        arg_orders.clear();
      }
    }
  }

  return wexpr;
}

WindowAggregateExecutor::WindowAggregateExecutor(
  BoundWindowExpression& wexpr, ClientContext& client,
  WindowSharedExpressions& shared)
  : WindowExecutor(SimplifyWindowedAggregate(wexpr, client), shared),
    mode(SDB_FAILURE_ARMED("window_mode_separate")
           ? WindowAggregationMode::SEPARATE
         : SDB_FAILURE_ARMED("window_mode_combine")
           ? WindowAggregationMode::COMBINE
           : WindowAggregationMode::WINDOW) {
  // Force naive for SEPARATE mode or for (currently!) unsupported functionality
  if (!Settings::Get<EnableOptimizerSetting>(client) ||
      mode == WindowAggregationMode::SEPARATE) {
    if (!WindowNaiveAggregator::CanAggregate(wexpr)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Cannot use non-aggregate window function with "
                              "naive window executor!"));
    }
    aggregator = std::make_unique<WindowNaiveAggregator>(*this, shared);
  } else if (WindowCountAggregator::CanAggregate(wexpr, mode)) {
    aggregator = std::make_unique<WindowCountAggregator>(wexpr, shared);
  } else if (WindowDistinctAggregator::CanAggregate(wexpr)) {
    // build a merge sort tree
    // see https://dl.acm.org/doi/pdf/10.1145/3514221.3526184
    aggregator =
      std::make_unique<WindowDistinctAggregator>(wexpr, shared, client);
  } else if (WindowConstantAggregator::CanAggregate(wexpr)) {
    aggregator =
      std::make_unique<WindowConstantAggregator>(wexpr, shared, client);
  } else if (WindowCustomAggregator::CanAggregate(wexpr, mode)) {
    aggregator = std::make_unique<WindowCustomAggregator>(wexpr, shared);
  } else if (WindowSlidingAggregator::CanAggregate(wexpr, mode)) {
    aggregator = std::make_unique<WindowSlidingAggregator>(wexpr, shared);
  } else if (WindowSegmentTree::CanAggregate(wexpr)) {
    // build a segment tree for frame-adhering aggregates
    // see http://www.vldb.org/pvldb/vol8/p1058-leis.pdf
    aggregator = std::make_unique<WindowSegmentTree>(wexpr, shared);
  } else if (WindowNaiveAggregator::CanAggregate(wexpr)) {
    // No accelerator can handle this combination, so fall back to naïve.
    aggregator = std::make_unique<WindowNaiveAggregator>(*this, shared);
  } else {
    // This shouldn't happen, if we get here, the binder messed up
    // Non-aggregate window functions that can't be handled by the
    // WindowCustomAggregator due to e.g. a ORDER BY clause should have been
    // caught in the binder.
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "Could not create a window aggregator with the given parameters!"));
  }

  // Compute the FILTER with the other eval columns.
  // Anyone who needs it can then convert it to the form they need.
  if (wexpr.Filter()) {
    const auto filter_idx = shared.RegisterSink(wexpr.Filter());
    filter_ref = std::make_unique<BoundReferenceExpression>(
      wexpr.Filter()->GetReturnType(), filter_idx);
  }
}

WindowAggregateExecutorGlobalState::WindowAggregateExecutorGlobalState(
  ClientContext& client, const WindowAggregateExecutor& executor,
  const idx_t group_count, const ValidityMask& partition_mask,
  const ValidityMask& order_mask)
  : WindowExecutorGlobalState(client, executor, group_count, partition_mask,
                              order_mask),
    filter_ref(executor.filter_ref.get()) {
  const auto& group_starts =
    HasPeerBounds(executor.wexpr) ? order_mask : partition_mask;
  gsink =
    executor.aggregator->GetGlobalState(client, group_count, group_starts);
}

std::unique_ptr<GlobalSinkState> WindowAggregateExecutor::GetGlobalState(
  ClientContext& client, const idx_t payload_count,
  const ValidityMask& partition_mask, const ValidityMask& order_mask) const {
  return std::make_unique<WindowAggregateExecutorGlobalState>(
    client, *this, payload_count, partition_mask, order_mask);
}

class WindowAggregateExecutorLocalState : public WindowExecutorLocalState {
 public:
  WindowAggregateExecutorLocalState(ExecutionContext& context,
                                    const GlobalSinkState& gstate,
                                    const WindowAggregator& aggregator)
    : WindowExecutorLocalState(
        context, downCast<WindowAggregateExecutorGlobalState>(gstate)),
      filter_executor(context.client) {
    auto& gastate = downCast<WindowAggregateExecutorGlobalState>(gstate);
    aggregator_state = aggregator.GetLocalState(context, *gastate.gsink);

    // evaluate the FILTER clause and stuff it into a large mask for compactness
    // and reuse
    auto filter_ref = gastate.filter_ref;
    if (filter_ref) {
      filter_executor.AddExpression(*filter_ref);
      filter_sel.Initialize(STANDARD_VECTOR_SIZE);
    }
  }

 public:
  // state of aggregator
  std::unique_ptr<LocalSinkState> aggregator_state;
  //! Executor for any filter clause
  ExpressionExecutor filter_executor;
  //! Result of filtering
  SelectionVector filter_sel;
};

std::unique_ptr<LocalSinkState> WindowAggregateExecutor::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  return std::make_unique<WindowAggregateExecutorLocalState>(context, gstate,
                                                             *aggregator);
}

void WindowAggregateExecutor::Sink(ExecutionContext& context,
                                   DataChunk& sink_chunk, DataChunk& coll_chunk,
                                   const idx_t input_idx,
                                   OperatorSinkInput& sink) const {
  auto& gastate =
    downCast<WindowAggregateExecutorGlobalState>(sink.global_state);
  auto& lastate = downCast<WindowAggregateExecutorLocalState>(sink.local_state);
  auto& filter_sel = lastate.filter_sel;
  auto& filter_executor = lastate.filter_executor;

  idx_t filtered = 0;
  SelectionVector* filtering = nullptr;
  if (gastate.filter_ref) {
    filtering = &filter_sel;
    filtered = filter_executor.SelectExpression(sink_chunk, filter_sel);
  }

  D_ASSERT(aggregator);
  OperatorSinkInput asink{*gastate.gsink, *lastate.aggregator_state,
                          sink.interrupt_state};
  aggregator->Sink(context, sink_chunk, coll_chunk, input_idx, filtering,
                   filtered, asink);

  WindowExecutor::Sink(context, sink_chunk, coll_chunk, input_idx, sink);
}

static void ApplyWindowStats(const WindowBoundary& boundary, FrameDelta& delta,
                             BaseStatistics* base, bool is_start) {
  // Avoid overflow by clamping to the frame bounds
  auto base_stats = delta;

  switch (boundary) {
    case WindowBoundary::UNBOUNDED_PRECEDING:
      if (is_start) {
        delta.end = 0;
        return;
      }
      break;
    case WindowBoundary::UNBOUNDED_FOLLOWING:
      if (!is_start) {
        delta.begin = 0;
        return;
      }
      break;
    case WindowBoundary::CURRENT_ROW_ROWS:
      delta.begin = delta.end = 0;
      return;
    case WindowBoundary::EXPR_PRECEDING_ROWS:
      if (base && base->GetStatsType() == StatisticsType::NUMERIC_STATS &&
          NumericStats::HasMinMax(*base)) {
        // Preceding so negative offset from current row
        base_stats.begin = NumericStats::GetMin<int64_t>(*base);
        base_stats.end = NumericStats::GetMax<int64_t>(*base);
        if (delta.begin < base_stats.end && base_stats.end < delta.end) {
          delta.begin = -base_stats.end;
        }
        if (delta.begin < base_stats.begin && base_stats.begin < delta.end) {
          delta.end = -base_stats.begin + 1;
        }
      }
      return;
    case WindowBoundary::EXPR_FOLLOWING_ROWS:
      if (base && base->GetStatsType() == StatisticsType::NUMERIC_STATS &&
          NumericStats::HasMinMax(*base)) {
        base_stats.begin = NumericStats::GetMin<int64_t>(*base);
        base_stats.end = NumericStats::GetMax<int64_t>(*base);
        if (base_stats.end < delta.end) {
          delta.end = base_stats.end + 1;
        }
      }
      return;

    case WindowBoundary::CURRENT_ROW_RANGE:
    case WindowBoundary::EXPR_PRECEDING_RANGE:
    case WindowBoundary::EXPR_FOLLOWING_RANGE:
      return;
    case WindowBoundary::CURRENT_ROW_GROUPS:
    case WindowBoundary::EXPR_PRECEDING_GROUPS:
    case WindowBoundary::EXPR_FOLLOWING_GROUPS:
      return;
    case WindowBoundary::INVALID:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG(is_start ? "Unknown window start boundary"
                                       : "Unknown window end boundary"));
  }

  if (is_start) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported window start boundary"));
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported window end boundary"));
  }
}

void WindowAggregateExecutor::Finalize(ExecutionContext& context,
                                       CollectionPtr collection,
                                       OperatorSinkInput& sink) const {
  WindowExecutor::Finalize(context, collection, sink);

  auto& gastate =
    downCast<WindowAggregateExecutorGlobalState>(sink.global_state);
  auto& gsink = gastate.gsink;
  D_ASSERT(aggregator);

  // Estimate the frame statistics
  // Default to the entire partition if we don't know anything
  FrameStats stats;
  const auto count = NumericCast<int64_t>(gastate.payload_count);

  // First entry is the frame start
  stats[0] = FrameDelta(-count, count);
  auto base = wexpr.ExprStats().empty() ? nullptr : wexpr.ExprStats()[0].get();
  ApplyWindowStats(wexpr.WindowStart(), stats[0], base, true);

  // Second entry is the frame end
  stats[1] = FrameDelta(-count, count);
  base = wexpr.ExprStats().empty() ? nullptr : wexpr.ExprStats()[1].get();
  ApplyWindowStats(wexpr.WindowEnd(), stats[1], base, false);

  auto& lastate = downCast<WindowAggregateExecutorLocalState>(sink.local_state);
  OperatorSinkInput asink{*gsink, *lastate.aggregator_state,
                          sink.interrupt_state};
  aggregator->Finalize(context, collection, stats, asink);
}

void WindowAggregateExecutor::EvaluateInternal(ExecutionContext& context,
                                               DataChunk& eval_chunk,
                                               DataChunk& bounds,
                                               Vector& result, idx_t row_idx,
                                               OperatorSinkInput& sink) const {
  auto& gastate =
    downCast<WindowAggregateExecutorGlobalState>(sink.global_state);
  auto& lastate = downCast<WindowAggregateExecutorLocalState>(sink.local_state);
  auto& gsink = gastate.gsink;
  D_ASSERT(aggregator);

  OperatorSinkInput asink{*gsink, *lastate.aggregator_state,
                          sink.interrupt_state};
  aggregator->Evaluate(context, bounds, result, bounds.size(), row_idx, asink);
}

}  // namespace duckdb
