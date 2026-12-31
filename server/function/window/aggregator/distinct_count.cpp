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

#include "server/function/window/aggregator/distinct_count.hpp"

#include <algorithm>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window/aggregator/count.hpp"
#include "server/function/window/counted_rows.hpp"
#include "server/function/window/equal_rows.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {
namespace {

class WindowDistinctCountGlobalState final : public GlobalSinkState {
 public:
  WindowDistinctCountGlobalState(ClientContext& client,
                                 const WindowAggregator& aggregator,
                                 const idx_t count,
                                 const ValidityMask& partition_mask)
    : equal_rows(client, aggregator.arg_types, aggregator.child_idx, count,
                 &partition_mask, true) {}

  WindowEqualRows equal_rows;
};

class WindowDistinctCountLocalState final : public LocalSinkState {
 public:
  WindowDistinctCountLocalState(ExecutionContext& context,
                                const WindowDistinctCountGlobalState& gstate)
    : equal_rows(context, gstate.equal_rows) {}

  WindowEqualRows::Local equal_rows;
  FrameBounds frame;
  int64_t distinct_count = 0;
};

bool IsConstant(const std::unique_ptr<Expression>& boundary) {
  return !boundary || boundary->IsFoldable();
}

}  // namespace

bool WindowDistinctCountAggregator::CanAggregate(
  const BoundWindowExpression& wexpr) {
  return wexpr.AggregateFunction() && wexpr.Distinct() &&
         WindowCountAggregator::IsCount(*wexpr.AggregateFunction()) &&
         wexpr.WindowExclude() == WindowExcludeMode::NO_OTHER &&
         IsConstant(wexpr.StartExpr()) && IsConstant(wexpr.EndExpr());
}

WindowDistinctCountAggregator::WindowDistinctCountAggregator(
  const BoundWindowExpression& wexpr, WindowSharedExpressions& shared)
  : WindowAggregator(wexpr, shared, true) {}

std::unique_ptr<GlobalSinkState> WindowDistinctCountAggregator::GetGlobalState(
  ClientContext& client, const idx_t group_count,
  const ValidityMask& partition_mask) const {
  return std::make_unique<WindowDistinctCountGlobalState>(
    client, *this, group_count, partition_mask);
}

std::unique_ptr<LocalSinkState> WindowDistinctCountAggregator::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  return std::make_unique<WindowDistinctCountLocalState>(
    context, downCast<WindowDistinctCountGlobalState>(gstate));
}

void WindowDistinctCountAggregator::Sink(
  ExecutionContext& context, DataChunk& sink_chunk, DataChunk& coll_chunk,
  const idx_t input_idx, optional_ptr<SelectionVector> filter_sel,
  const idx_t filtered, OperatorSinkInput& sink) {
  WindowCountedRows counted(sink_chunk.size(), filter_sel, filtered);
  counted.KeepValid(sink_chunk.data[child_idx[0]]);
  downCast<WindowDistinctCountLocalState>(sink.local_state)
    .equal_rows.Sink(
      context,
      downCast<WindowDistinctCountGlobalState>(sink.global_state).equal_rows,
      sink_chunk, input_idx, counted, sink.interrupt_state);
}

void WindowDistinctCountAggregator::Finalize(ExecutionContext& context,
                                             CollectionPtr collection,
                                             const FrameStats& stats,
                                             OperatorSinkInput& sink) {
  downCast<WindowDistinctCountGlobalState>(sink.global_state)
    .equal_rows.Finalize(context, sink.interrupt_state);
}

void WindowDistinctCountAggregator::Evaluate(ExecutionContext& context,
                                             const DataChunk& bounds,
                                             Vector& result, const idx_t count,
                                             const idx_t row_idx,
                                             OperatorSinkInput& sink) const {
  const auto& gstate =
    downCast<WindowDistinctCountGlobalState>(sink.global_state);
  auto& lstate = downCast<WindowDistinctCountLocalState>(sink.local_state);
  auto& frame = lstate.frame;
  auto& distinct_count = lstate.distinct_count;
  const auto begins =
    FlatVector::GetData<const idx_t>(bounds.data[FRAME_BEGIN]);
  const auto ends = FlatVector::GetData<const idx_t>(bounds.data[FRAME_END]);
  const auto previous = gstate.equal_rows.Previous();
  const auto next = gstate.equal_rows.Next();
  auto results = FlatVector::GetDataMutable<int64_t>(result);
  for (idx_t i = 0; i < count; ++i) {
    const auto begin = begins[i];
    const auto end = std::max(ends[i], begin);
    if (begin < frame.start || begin >= frame.end || end < frame.end) {
      frame = FrameBounds(begin, begin);
      distinct_count = 0;
    }
    for (; frame.end < end; ++frame.end) {
      distinct_count += previous[frame.end] <= frame.start;
    }
    for (; frame.start < begin; ++frame.start) {
      distinct_count -= next[frame.start] >= frame.end;
    }
    results[i] = distinct_count;
  }
}

}  // namespace duckdb
