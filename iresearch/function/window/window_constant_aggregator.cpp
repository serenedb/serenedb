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

#include "iresearch/function/window/window_constant_aggregator.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/function/aggregate/aggregate_runs.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/window/window_aggregate_states.hpp"
#include "iresearch/function/window/window_shared_expressions.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowConstantAggregatorGlobalState
//===--------------------------------------------------------------------===//

class WindowConstantAggregatorGlobalState : public WindowAggregatorGlobalState {
 public:
  WindowConstantAggregatorGlobalState(
    ClientContext& context, const WindowConstantAggregator& aggregator,
    idx_t count, const ValidityMask& partition_mask);

  void Finalize(const FrameStats& stats);

  ~WindowConstantAggregatorGlobalState() override { statef.Destroy(); }

  //! Reused result state container for the window functions
  WindowAggregateStates statef;
  //! Aggregate results
  std::unique_ptr<Vector> results;
};

WindowConstantAggregatorGlobalState::WindowConstantAggregatorGlobalState(
  ClientContext& client, const WindowConstantAggregator& aggregator,
  idx_t group_count, const ValidityMask& partition_mask)
  : WindowAggregatorGlobalState(client, aggregator, STANDARD_VECTOR_SIZE),
    statef(client, aggr) {
  BuildPartitionOffsets(group_count, partition_mask);

  // Initialise the vector for caching the results
  results = std::make_unique<Vector>(aggregator.result_type,
                                     partition_offsets.size() - 1);

  // Initialise the final states
  statef.Initialize(partition_offsets.size() - 1);
}

//===--------------------------------------------------------------------===//
// WindowConstantAggregatorLocalState
//===--------------------------------------------------------------------===//
class WindowConstantAggregatorLocalState : public WindowAggregatorLocalState {
 public:
  WindowConstantAggregatorLocalState(
    ExecutionContext& context,
    const WindowConstantAggregatorGlobalState& gstate);
  ~WindowConstantAggregatorLocalState() override = default;

  void Sink(ExecutionContext& context, DataChunk& sink_chunk,
            DataChunk& coll_chunk, idx_t input_idx,
            optional_ptr<SelectionVector> filter_sel, idx_t filtered);
  void Combine(WindowConstantAggregatorGlobalState& gstate);

 public:
  //! The global state we are sharing
  const WindowConstantAggregatorGlobalState& gstate;
  //! Chunk for referencing the input columns
  DataChunk inputs;
  AggregateRuns runs;
  //! Reused result state container for the window functions
  WindowAggregateStates statef;
  //! The current result partition being read
  idx_t partition;
  //! Shared SV for evaluation
  SelectionVector matches;
};

WindowConstantAggregatorLocalState::WindowConstantAggregatorLocalState(
  ExecutionContext& context, const WindowConstantAggregatorGlobalState& gstate)
  : WindowAggregatorLocalState(context),
    gstate(gstate),
    statef(context.client, gstate.statef.aggr),
    partition(0) {
  matches.Initialize();

  // Start the aggregates
  auto& partition_offsets = gstate.partition_offsets;
  auto& aggregator = gstate.aggregator;
  statef.Initialize(partition_offsets.size() - 1);

  inputs.InitializeEmpty(aggregator.arg_types);

  gstate.locals++;
}

//===--------------------------------------------------------------------===//
// WindowConstantAggregator
//===--------------------------------------------------------------------===//
bool WindowConstantAggregator::CanAggregate(
  const BoundWindowExpression& wexpr) {
  if (!wexpr.AggregateFunction()) {
    return false;
  }

  // The function must be able to be used as an aggregate
  if (!wexpr.AggregateFunction()->CanAggregate()) {
    return false;
  }

  // window exclusion cannot be handled by constant aggregates
  if (wexpr.WindowExclude() != WindowExcludeMode::NO_OTHER) {
    return false;
  }

  // DISTINCT aggregation cannot be handled by constant aggregation
  if (wexpr.Distinct()) {
    return false;
  }

  // COUNT(*) is already handled efficiently by segment trees.
  if (wexpr.GetChildren().empty()) {
    return false;
  }

  /*
      The default framing option is RANGE UNBOUNDED PRECEDING, which
      is the same as RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT
      ROW; it sets the frame to be all rows from the partition start
      up through the current row's last peer (a row that the window's
      ORDER BY clause considers equivalent to the current row; all
      rows are peers if there is no ORDER BY). In general, UNBOUNDED
      PRECEDING means that the frame starts with the first row of the
      partition, and similarly UNBOUNDED FOLLOWING means that the
      frame ends with the last row of the partition, regardless of
      RANGE, ROWS or GROUPS mode. In ROWS mode, CURRENT ROW means that
      the frame starts or ends with the current row; but in RANGE or
      GROUPS mode it means that the frame starts or ends with the
      current row's first or last peer in the ORDER BY ordering. The
      offset PRECEDING and offset FOLLOWING options vary in meaning
      depending on the frame mode.
  */
  switch (wexpr.WindowStart()) {
    case WindowBoundary::UNBOUNDED_PRECEDING:
      break;
    case WindowBoundary::CURRENT_ROW_RANGE:
      if (!wexpr.OrderBy().empty()) {
        return false;
      }
      break;
    default:
      return false;
  }

  switch (wexpr.WindowEnd()) {
    case WindowBoundary::UNBOUNDED_FOLLOWING:
      break;
    case WindowBoundary::CURRENT_ROW_RANGE:
      if (!wexpr.OrderBy().empty()) {
        return false;
      }
      break;
    default:
      return false;
  }

  return true;
}

BoundWindowExpression& WindowConstantAggregator::RebindAggregate(
  ClientContext& context, BoundWindowExpression& wexpr) {
  FunctionBinder::BindSortedAggregate(context, wexpr);

  return wexpr;
}

WindowConstantAggregator::WindowConstantAggregator(
  BoundWindowExpression& wexpr, WindowSharedExpressions& shared,
  ClientContext& context)
  : WindowAggregator(RebindAggregate(context, wexpr)) {
  // We only need these values for Sink
  for (auto& child : wexpr.GetChildren()) {
    child_idx.emplace_back(shared.RegisterSink(child));
  }
}

std::unique_ptr<GlobalSinkState> WindowConstantAggregator::GetGlobalState(
  ClientContext& context, idx_t group_count,
  const ValidityMask& partition_mask) const {
  return std::make_unique<WindowConstantAggregatorGlobalState>(
    context, *this, group_count, partition_mask);
}

void WindowConstantAggregator::Sink(ExecutionContext& context,
                                    DataChunk& sink_chunk,
                                    DataChunk& coll_chunk, idx_t input_idx,
                                    optional_ptr<SelectionVector> filter_sel,
                                    idx_t filtered, OperatorSinkInput& sink) {
  auto& lastate =
    downCast<WindowConstantAggregatorLocalState>(sink.local_state);

  lastate.Sink(context, sink_chunk, coll_chunk, input_idx, filter_sel,
               filtered);
}

void WindowConstantAggregatorLocalState::Sink(
  ExecutionContext& context, DataChunk& sink_chunk, DataChunk& coll_chunk,
  idx_t row, optional_ptr<SelectionVector> filter_sel, idx_t filtered) {
  const auto& aggr = gstate.aggr;
  const auto& child_idx = gstate.aggregator.child_idx;
  const auto rows = filter_sel ? filtered : sink_chunk.size();
  for (column_t c = 0; c < child_idx.size(); ++c) {
    auto& column = sink_chunk.data[child_idx[c]];
    if (filter_sel) {
      inputs.data[c].Slice(column, *filter_sel, filtered);
    } else {
      inputs.data[c].Reference(column);
    }
  }

  const auto& partition_offsets = gstate.partition_offsets;
  auto partition = idx_t(absl::c_upper_bound(partition_offsets, row) -
                         partition_offsets.begin()) -
                   1;
  const auto* states = statef.GetData();
  const auto row_of = [&](idx_t i) {
    return row + (filter_sel ? filter_sel->get_index(i) : i);
  };
  runs.Clear();
  for (idx_t begin = 0; begin < rows; ++partition) {
    const auto partition_end = partition_offsets[partition + 1];
    auto end = begin;
    if (!filter_sel) {
      end = std::min(partition_end - row, rows);
    }
    while (end < rows && row_of(end) < partition_end) {
      ++end;
    }
    if (end != begin) {
      runs.Add(states[partition], end - begin);
      begin = end;
    }
  }
  if (runs.Runs()) {
    AggregateInputData aggr_input_data(aggr, statef.allocator);
    runs.Update(aggr.function, aggr_input_data, inputs.data.data(),
                inputs.ColumnCount());
  }
}

void WindowConstantAggregator::Finalize(ExecutionContext& context,
                                        CollectionPtr collection,
                                        const FrameStats& stats,
                                        OperatorSinkInput& sink) {
  auto& gastate =
    downCast<WindowConstantAggregatorGlobalState>(sink.global_state);
  auto& lastate =
    downCast<WindowConstantAggregatorLocalState>(sink.local_state);

  // Single-threaded combine
  absl::MutexLock finalize_guard(gastate.lock);
  lastate.statef.Combine(gastate.statef);
  lastate.statef.Destroy();

  if (!--gastate.locals) {
    gastate.statef.Finalize(*gastate.results);
  }
}

std::unique_ptr<LocalSinkState> WindowConstantAggregator::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  return std::make_unique<WindowConstantAggregatorLocalState>(
    context, downCast<WindowConstantAggregatorGlobalState>(gstate));
}

void WindowConstantAggregator::Evaluate(ExecutionContext& context,
                                        const DataChunk& bounds, Vector& result,
                                        idx_t count, idx_t row_idx,
                                        OperatorSinkInput& sink) const {
  auto& gasink =
    downCast<WindowConstantAggregatorGlobalState>(sink.global_state);
  const auto& partition_offsets = gasink.partition_offsets;
  const auto& results = *gasink.results;

  auto begins = FlatVector::GetData<const idx_t>(bounds.data[FRAME_BEGIN]);
  // Chunk up the constants and copy them one at a time
  auto& lcstate =
    downCast<WindowConstantAggregatorLocalState>(sink.local_state);
  idx_t matched = 0;
  idx_t target_offset = 0;
  for (idx_t i = 0; i < count; ++i) {
    const auto begin = begins[i];
    // Find the partition containing [begin, end)
    while (partition_offsets[lcstate.partition + 1] <= begin) {
      // Flush the previous partition's data
      if (matched) {
        VectorOperations::Copy(results, result, lcstate.matches, matched, 0,
                               target_offset);
        target_offset += matched;
        matched = 0;
      }
      ++lcstate.partition;
    }

    lcstate.matches.set_index(matched++, lcstate.partition);
  }

  // Flush the last partition
  if (matched) {
    // Optimize constant result
    if (target_offset == 0 && matched == count) {
      VectorOperations::Copy(results, result, lcstate.matches, 1, 0,
                             target_offset);
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
    } else {
      VectorOperations::Copy(results, result, lcstate.matches, matched, 0,
                             target_offset);
    }
  }
}

}  // namespace duckdb
