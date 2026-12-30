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

#include "server/function/window/aggregator/aggregator.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window/collection.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowAggregator
//===--------------------------------------------------------------------===//
WindowAggregator::WindowAggregator(const BoundWindowExpression& wexpr,
                                   WindowSharedExpressions& shared,
                                   const bool arguments_in_sink)
  : wexpr(wexpr),
    aggr(wexpr),
    result_type(wexpr.GetReturnType()),
    state_size(aggr.function.GetStateSize(aggr.GetFunctionData())),
    exclude_mode(wexpr.WindowExclude()),
    arguments_in_sink(arguments_in_sink) {
  for (auto& child : wexpr.GetChildren()) {
    arg_types.emplace_back(child->GetReturnType());
    child_idx.emplace_back(arguments_in_sink
                             ? shared.RegisterSink(child)
                             : shared.RegisterCollection(child, false));
  }
}

WindowAggregator::~WindowAggregator() = default;

WindowAggregatorGlobalState::WindowAggregatorGlobalState(
  ClientContext& client, const WindowAggregator& aggregator_p,
  idx_t group_count)
  : client(client),
    allocator(BufferAllocator::Get(client)),
    aggregator(aggregator_p),
    aggr(aggregator.wexpr),
    finalized(0) {
  if (aggr.filter) {
    // Start with all invalid and set the ones that pass
    filter_mask.Initialize(group_count, false);
  } else {
    filter_mask.InitializeEmpty(group_count);
  }
}

std::unique_ptr<GlobalSinkState> WindowAggregator::GetGlobalState(
  ClientContext& context, idx_t group_count, const ValidityMask&) const {
  return std::make_unique<WindowAggregatorGlobalState>(context, *this,
                                                       group_count);
}

WindowAggregatorLocalState::WindowAggregatorLocalState(
  ExecutionContext& context)
  : allocator(BufferAllocator::Get(context.client)) {}

void WindowAggregatorLocalState::Sink(ExecutionContext& context,
                                      WindowAggregatorGlobalState& gastate,
                                      DataChunk& sink_chunk,
                                      DataChunk& coll_chunk, idx_t input_idx) {}

void WindowAggregator::Sink(ExecutionContext& context, DataChunk& sink_chunk,
                            DataChunk& coll_chunk, idx_t input_idx,
                            optional_ptr<SelectionVector> filter_sel,
                            idx_t filtered, OperatorSinkInput& sink) {
  auto& gastate = downCast<WindowAggregatorGlobalState>(sink.global_state);
  auto& lastate = downCast<WindowAggregatorLocalState>(sink.local_state);
  lastate.Sink(context, gastate, sink_chunk, coll_chunk, input_idx);
  if (filter_sel) {
    auto& filter_mask = gastate.filter_mask;
    for (idx_t f = 0; f < filtered; ++f) {
      filter_mask.SetValid(input_idx + filter_sel->get_index(f));
    }
  }
}

void WindowAggregatorLocalState::InitSubFrames(
  SubFrames& frames, const WindowExcludeMode exclude_mode) {
  idx_t nframes = 0;
  switch (exclude_mode) {
    case WindowExcludeMode::NO_OTHER:
      nframes = 1;
      break;
    case WindowExcludeMode::TIES:
      nframes = 3;
      break;
    case WindowExcludeMode::CURRENT_ROW:
    case WindowExcludeMode::GROUP:
      nframes = 2;
      break;
  }
  frames.resize(nframes, {0, 0});
}

void WindowAggregatorLocalState::Finalize(ExecutionContext& context,
                                          WindowAggregatorGlobalState& gastate,
                                          CollectionPtr collection) {
  // Prepare to scan
  if (!cursor) {
    cursor =
      std::make_unique<WindowCursor>(*collection, gastate.aggregator.child_idx);
  }
}

void WindowAggregator::Finalize(ExecutionContext& context,
                                CollectionPtr collection,
                                const FrameStats& stats,
                                OperatorSinkInput& sink) {
  auto& gasink = downCast<WindowAggregatorGlobalState>(sink.global_state);
  auto& lastate = downCast<WindowAggregatorLocalState>(sink.local_state);
  lastate.Finalize(context, gasink, collection);
}

}  // namespace duckdb
