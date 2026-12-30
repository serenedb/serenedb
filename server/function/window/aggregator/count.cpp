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

#include "server/function/window/aggregator/count.hpp"

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/utils/containers/wavelet_matrix.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/window/counted_rows.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

class WindowCountGlobalState : public WindowAggregatorGlobalState {
 public:
  WindowCountGlobalState(ClientContext& client,
                         const WindowCountAggregator& aggregator,
                         const idx_t group_count)
    : WindowAggregatorGlobalState(client, aggregator, 0),
      counts_all(!aggr.filter && aggregator.child_idx.empty()) {
    if (!counts_all) {
      counted = irs::RankBitVector{group_count};
    }
  }

  void Finish() {
    static constexpr idx_t UNIT_ROWS = 1 << 16;
    if (counts_all) {
      return;
    }
    steps.RunRows(KEEP_MASKED, filter_mask.Capacity(), UNIT_ROWS,
                  [&](const idx_t begin, const idx_t end) {
                    filter_mask.VisitWords(
                      begin, end, [&](const idx_t word, const uint64_t rows) {
                        counted.KeepInWord(word, rows);
                      });
                  });
    steps.Run(FINISH, 1, [&](idx_t) { counted.Finish(); });
  }

  idx_t Count(const idx_t begin, const idx_t end) const {
    if (begin >= end) {
      return 0;
    }
    return counts_all ? end - begin : counted.Rank1(end) - counted.Rank1(begin);
  }

  const bool counts_all;
  irs::RankBitVector counted;

 private:
  enum Step : uint8_t {
    KEEP_MASKED,
    FINISH,
    STEPS,
  };

  SharedSteps steps{STEPS};
};

class WindowCountLocalState : public WindowAggregatorLocalState {
 public:
  using WindowAggregatorLocalState::WindowAggregatorLocalState;
};

bool WindowCountAggregator::IsCount(const BoundAggregateFunction& function) {
  const auto update = function.GetStateUpdateCallback();
  return update == CountStarFun::GetFunction().GetStateUpdateCallback() ||
         update == CountFunctionBase::GetFunction().GetStateUpdateCallback();
}

bool WindowCountAggregator::CanAggregate(const BoundWindowExpression& wexpr,
                                         const WindowAggregationMode mode) {
  return wexpr.AggregateFunction() && mode < WindowAggregationMode::COMBINE &&
         !wexpr.Distinct() && IsCount(*wexpr.AggregateFunction());
}

WindowCountAggregator::WindowCountAggregator(const BoundWindowExpression& wexpr,
                                             WindowSharedExpressions& shared)
  : WindowAggregator(wexpr, shared, true) {}

std::unique_ptr<GlobalSinkState> WindowCountAggregator::GetGlobalState(
  ClientContext& client, const idx_t group_count, const ValidityMask&) const {
  return std::make_unique<WindowCountGlobalState>(client, *this, group_count);
}

std::unique_ptr<LocalSinkState> WindowCountAggregator::GetLocalState(
  ExecutionContext& context, const GlobalSinkState&) const {
  return std::make_unique<WindowCountLocalState>(context);
}

void WindowCountAggregator::Sink(ExecutionContext& context,
                                 DataChunk& sink_chunk, DataChunk& coll_chunk,
                                 const idx_t input_idx,
                                 optional_ptr<SelectionVector> filter_sel,
                                 const idx_t filtered,
                                 OperatorSinkInput& sink) {
  auto& gstate = downCast<WindowCountGlobalState>(sink.global_state);
  if (gstate.counts_all) {
    return;
  }

  WindowCountedRows rows(sink_chunk.size(), filter_sel, filtered);
  if (!child_idx.empty()) {
    rows.KeepValid(sink_chunk.data[child_idx[0]]);
  }
  rows.AddTo(gstate.counted, input_idx);
}

void WindowCountAggregator::Finalize(ExecutionContext& context,
                                     CollectionPtr collection,
                                     const FrameStats& stats,
                                     OperatorSinkInput& sink) {
  downCast<WindowCountGlobalState>(sink.global_state).Finish();
}

void WindowCountAggregator::Evaluate(ExecutionContext& context,
                                     const DataChunk& bounds, Vector& result,
                                     const idx_t count, const idx_t row_idx,
                                     OperatorSinkInput& sink) const {
  const auto& gstate = downCast<WindowCountGlobalState>(sink.global_state);
  const auto begins =
    FlatVector::GetData<const idx_t>(bounds.data[FRAME_BEGIN]);
  const auto ends = FlatVector::GetData<const idx_t>(bounds.data[FRAME_END]);
  const auto peer_begins =
    FlatVector::GetData<const idx_t>(bounds.data[PEER_BEGIN]);
  const auto peer_ends =
    FlatVector::GetData<const idx_t>(bounds.data[PEER_END]);
  auto results = FlatVector::GetDataMutable<int64_t>(result);
  if (exclude_mode == WindowExcludeMode::NO_OTHER) {
    irs::Resolve(gstate.counts_all, [&]<bool COUNTS_ALL> {
      const auto rows_before = [&](const idx_t row) -> idx_t {
        return COUNTS_ALL ? row : gstate.counted.Rank1(row);
      };
      idx_t begin = 0;
      idx_t skipped = 0;
      for (idx_t i = 0; i < count; ++i) {
        if (begins[i] != begin) {
          begin = begins[i];
          skipped = rows_before(begin);
        }
        results[i] = ends[i] > begin ? rows_before(ends[i]) - skipped : 0;
      }
    });
    return;
  }
  for (idx_t i = 0; i < count; ++i) {
    auto rows = gstate.Count(begins[i], ends[i]);
    const auto count_within = [&](const idx_t begin, const idx_t end) {
      return gstate.Count(std::max(begins[i], begin), std::min(ends[i], end));
    };
    const auto row = row_idx + i;
    const auto current = count_within(row, row + 1);
    if (exclude_mode == WindowExcludeMode::CURRENT_ROW) {
      rows -= current;
    } else {
      rows -= count_within(peer_begins[i], peer_ends[i]);
      rows += exclude_mode == WindowExcludeMode::TIES ? current : 0;
    }
    results[i] = UnsafeNumericCast<int64_t>(rows);
  }
}

}  // namespace duckdb
