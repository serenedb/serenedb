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

#include "iresearch/function/window/window_custom_aggregator.hpp"

#include "iresearch/common/enums/window_aggregation_mode.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowCustomAggregator
//===--------------------------------------------------------------------===//
bool WindowCustomAggregator::CanAggregate(const BoundWindowExpression& wexpr,
                                          WindowAggregationMode mode) {
  if (!wexpr.AggregateFunction()) {
    return false;
  }

  if (!wexpr.AggregateFunction()->CanWindow()) {
    return false;
  }

  // ORDER BY arguments are not currently supported
  if (!wexpr.ArgOrders().empty()) {
    return false;
  }

  // DISTINCT is not currently supported
  if (wexpr.Distinct()) {
    return false;
  }

  return (mode < WindowAggregationMode::COMBINE);
}

WindowCustomAggregator::WindowCustomAggregator(
  const BoundWindowExpression& wexpr, WindowSharedExpressions& shared)
  : WindowAggregator(wexpr, shared) {}

WindowCustomAggregator::~WindowCustomAggregator() = default;

class WindowCustomAggregatorLocalState : public WindowAggregatorLocalState {
 public:
  WindowCustomAggregatorLocalState(ExecutionContext& context,
                                   const AggregateObject& aggr,
                                   const WindowExcludeMode exclude_mode);
  ~WindowCustomAggregatorLocalState() override;

 public:
  //! The aggregate function
  const AggregateObject aggr;
  //! Data pointer that contains a single state, shared by all the custom
  //! evaluators
  std::vector<data_t> state;
  //! Reused result state container for the window functions
  Vector statef;
  //! The frame boundaries, used for the window functions
  SubFrames frames;
  std::vector<SubFrames> batch_frames;
};

class WindowCustomAggregatorGlobalState : public WindowAggregatorGlobalState {
 public:
  using CollectionPtr = optional_ptr<WindowCollection>;

  WindowCustomAggregatorGlobalState(ClientContext& client,
                                    const WindowCustomAggregator& aggregator,
                                    idx_t group_count)
    : WindowAggregatorGlobalState(client, aggregator, group_count) {}

  //! Traditional packed filter mask for API
  ValidityMask filter_packed;
  //! Data pointer that contains a single local state, used for global custom
  //! window execution state
  std::unique_ptr<LocalSinkState> glstate;
  //! The argument data
  CollectionPtr collection;
  std::vector<column_t> input_ids;
  //! Column global validity flags
  std::vector<bool> all_valids;
  //! Frame statistics
  FrameStats stats;
};

WindowCustomAggregatorLocalState::WindowCustomAggregatorLocalState(
  ExecutionContext& context, const AggregateObject& aggr,
  const WindowExcludeMode exclude_mode)
  : WindowAggregatorLocalState(context),
    aggr(aggr),
    state(aggr.function.GetStateSize(aggr.GetFunctionData())),
    statef(Value::POINTER(CastPointerToValue(state.data())), count_t(1)),
    frames(3, {0, 0}) {
  // if we have a frame-by-frame method, share the single state
  AggregateStateInput state_input(aggr.function, aggr.GetFunctionData());
  data_ptr_t state_ptr = state.data();
  aggr.function.GetStateInitCallback()(state_input, &state_ptr, 1);

  InitSubFrames(frames, exclude_mode);
}

WindowCustomAggregatorLocalState::~WindowCustomAggregatorLocalState() {
  if (aggr.function.HasStateDestructorCallback()) {
    AggregateInputData aggr_input_data(aggr, allocator);
    aggr.function.GetStateDestructorCallback()(statef, aggr_input_data, 1);
  }
}

std::unique_ptr<GlobalSinkState> WindowCustomAggregator::GetGlobalState(
  ClientContext& context, idx_t group_count, const ValidityMask&) const {
  return std::make_unique<WindowCustomAggregatorGlobalState>(context, *this,
                                                             group_count);
}

void WindowCustomAggregator::Finalize(ExecutionContext& context,
                                      CollectionPtr collection,
                                      const FrameStats& stats,
                                      OperatorSinkInput& sink) {
  // Single threaded Finalize for now
  auto& gcsink = downCast<WindowCustomAggregatorGlobalState>(sink.global_state);
  absl::MutexLock gestate_guard(gcsink.lock);
  if (gcsink.finalized) {
    return;
  }

  WindowAggregator::Finalize(context, collection, stats, sink);

  gcsink.collection = collection;
  gcsink.input_ids = collection->InputIds(child_idx);
  auto inputs = collection->inputs.get();
  const auto count = collection->size();
  auto& all_valids = gcsink.all_valids;
  for (auto col_idx : child_idx) {
    all_valids.push_back(collection->all_valids[col_idx]);
  }
  auto& filter_mask = gcsink.filter_mask;
  auto& filter_packed = gcsink.filter_packed;
  filter_mask.Pack(filter_packed, filter_mask.Capacity());
  gcsink.glstate = GetLocalState(context, gcsink);

  if (aggr.function.HasWindowInitCallback()) {
    auto& gcstate = downCast<WindowCustomAggregatorLocalState>(*gcsink.glstate);
    WindowPartitionInput partition(context, inputs, count, gcsink.input_ids,
                                   all_valids, filter_packed, stats,
                                   sink.interrupt_state);

    AggregateInputData aggr_input_data(aggr, gcstate.allocator);
    aggr.function.GetWindowInitCallback()(aggr_input_data, partition,
                                          gcstate.state.data());
  }

  ++gcsink.finalized;
}

std::unique_ptr<LocalSinkState> WindowCustomAggregator::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  return std::make_unique<WindowCustomAggregatorLocalState>(context, aggr,
                                                            exclude_mode);
}

void WindowCustomAggregator::Evaluate(ExecutionContext& context,
                                      const DataChunk& bounds, Vector& result,
                                      idx_t count, idx_t row_idx,
                                      OperatorSinkInput& sink) const {
  auto& lcstate = downCast<WindowCustomAggregatorLocalState>(sink.local_state);
  auto& frames = lcstate.frames;
  const_data_ptr_t gstate_p = nullptr;
  auto& gcsink = downCast<WindowCustomAggregatorGlobalState>(sink.global_state);
  if (gcsink.glstate) {
    auto& gcstate = downCast<WindowCustomAggregatorLocalState>(*gcsink.glstate);
    gstate_p = gcstate.state.data();
  }

  auto collection = gcsink.collection;
  auto inputs = collection->inputs.get();
  auto& all_valids = gcsink.all_valids;
  auto& filter_packed = gcsink.filter_packed;
  auto& stats = gcsink.stats;
  WindowPartitionInput partition(context, inputs, collection->size(),
                                 gcsink.input_ids, all_valids, filter_packed,
                                 stats, sink.interrupt_state);

  // Batched window callback path: if the aggregate installs a batch callback,
  // collect all `count` rows' subframes into a contiguous array and hand them
  // off in a single call. This lets implementations amortise per-call
  // overhead (e.g., RPC extensions that would otherwise fire one call per
  // output row).
  if (aggr.function.HasWindowBatchCallback()) {
    auto& batch_frames = lcstate.batch_frames;
    if (batch_frames.size() < count) {
      batch_frames.resize(count);
    }
    EvaluateSubFrames(bounds, exclude_mode, count, row_idx, frames,
                      [&](idx_t i) { batch_frames[i] = frames; });
    AggregateInputData aggr_input_data(aggr, lcstate.allocator);
    aggr.function.GetWindowBatchCallback()(
      aggr_input_data, partition, gstate_p, lcstate.state.data(),
      batch_frames.data(), count, result, row_idx);
    return;
  }

  EvaluateSubFrames(bounds, exclude_mode, count, row_idx, frames, [&](idx_t i) {
    // Extract the range
    AggregateInputData aggr_input_data(aggr, lcstate.allocator);
    aggr.function.GetWindowCallback()(aggr_input_data, partition, gstate_p,
                                      lcstate.state.data(), frames, result, i);
  });
}

}  // namespace duckdb
