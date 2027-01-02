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

#include <algorithm>
#include <memory>

#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window/functions.hpp"
#include "server/function/window/ranking.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Streaming
//===--------------------------------------------------------------------===//
class WindowConstantStreamingState : public WindowExecutorStreamingState {
 public:
  explicit WindowConstantStreamingState(const Value& val)
    : vec(val, count_t(STANDARD_VECTOR_SIZE)) {}

  Vector vec;
};

template<auto VALUE>
static void StreamConstant(WindowFunction& fun) {
  fun.SetCanStreamCallback(
    [](ClientContext&, const BoundWindowExpression&, idx_t) { return true; });
  fun.SetStreamingStateCallback(
    [](ClientContext&, DataChunk&, const BoundWindowExpression&)
      -> std::unique_ptr<WindowExecutorStreamingState> {
      return std::make_unique<WindowConstantStreamingState>(
        Value::CreateValue(VALUE));
    });
  fun.SetStreamingDataCallback([](ExecutionContext&, DataChunk&, DataChunk&,
                                  Vector& result,
                                  WindowExecutorStreamingState& state) {
    // Reference constant vector
    result.Reference(downCast<WindowConstantStreamingState>(state).vec);
  });
}

//===--------------------------------------------------------------------===//
// Rank
//===--------------------------------------------------------------------===//
template<typename F>
static void ForEachRank(const WindowRankingGlobalState& gstate,
                        const WindowRankingRange& range,
                        const DataChunk& bounds, idx_t row_idx, F&& write) {
  const auto count = bounds.size();
  if (gstate.arg_order) {
    for (idx_t i = 0; i < count; ++i) {
      write(i,
            gstate.arg_order->Rank(range.begin[i], range.end[i], row_idx + i));
    }
    return;
  }
  const auto peer_begin =
    FlatVector::GetData<const idx_t>(bounds.data[PEER_BEGIN]);
  if (!gstate.use_framing) {
    for (idx_t i = 0; i < count; ++i) {
      write(i, peer_begin[i] - range.begin[i] + 1);
    }
    return;
  }
  for (idx_t i = 0; i < count; ++i) {
    // Clamp peer to the frame
    const auto begin = range.begin[i];
    write(i, std::clamp(peer_begin[i], begin, range.End(i)) - begin + 1);
  }
}

static void RankData(ExecutionContext& context, DataChunk& eval_chunk,
                     DataChunk& bounds, Vector& result, idx_t row_idx,
                     OperatorSinkInput& sink) {
  auto& gstate = downCast<WindowRankingGlobalState>(sink.global_state);
  auto rdata = FlatVector::Writer<int64_t>(result, bounds.size());
  ForEachRank(gstate, WindowRankingRange(bounds, gstate), bounds, row_idx,
              [&](idx_t, idx_t rank) {
                rdata.WriteValue(UnsafeNumericCast<int64_t>(rank));
              });
}

WindowFunction RankFun::GetFunction() {
  auto fun = WindowRankingExecutor::Create<WindowOrderIndex::Use::RANK_PEERS,
                                           PARTITION_BEGIN, PEER_BEGIN>(
    Name, LogicalType::BIGINT, ExpressionType::WINDOW_RANK, RankData);
  StreamConstant<int64_t(1)>(fun);
  return fun;
}

//===--------------------------------------------------------------------===//
// Dense Rank
//===--------------------------------------------------------------------===//
class WindowDenseRankLocalState : public WindowExecutorLocalState {
 public:
  using WindowExecutorLocalState::WindowExecutorLocalState;

  idx_t row_idx = DConstants::INVALID_INDEX;
  uint64_t dense_rank = 1;
};

static std::unique_ptr<LocalSinkState> DenseRankLocal(
  ExecutionContext& context, const GlobalSinkState& gstate) {
  return std::make_unique<WindowDenseRankLocalState>(
    context, downCast<WindowRankingGlobalState>(gstate));
}

static void DenseRankData(ExecutionContext& context, DataChunk& eval_chunk,
                          DataChunk& bounds, Vector& result, idx_t row_idx,
                          OperatorSinkInput& sink) {
  auto& state = downCast<WindowDenseRankLocalState>(sink.local_state);
  const auto count = bounds.size();

  auto& order_mask =
    downCast<WindowRankingGlobalState>(sink.global_state).order_mask;
  auto partition_begin =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_BEGIN]);
  auto peer_begin = FlatVector::GetData<const idx_t>(bounds.data[PEER_BEGIN]);
  auto rdata = FlatVector::Writer<int64_t>(result, count);

  // Reset to "previous" row
  // Resetting is slow because we have to rescan the mask.
  // So check whether we are just picking up where we left off.
  // This is common because the main window operator
  // evaluates maximally sized runs for each hash group.
  if (state.row_idx != row_idx) {
    // The previous dense rank is the number of order mask bits in
    // [partition_begin, row_idx)
    state.dense_rank = 0;

    auto order_begin = partition_begin[0];
    idx_t begin_idx;
    idx_t begin_offset;
    order_mask.GetEntryIndex(order_begin, begin_idx, begin_offset);

    auto order_end = row_idx;
    idx_t end_idx;
    idx_t end_offset;
    order_mask.GetEntryIndex(order_end, end_idx, end_offset);

    // If they are in the same entry, just loop
    if (begin_idx == end_idx) {
      const auto entry = order_mask.GetValidityEntry(begin_idx);
      for (; begin_offset < end_offset; ++begin_offset) {
        state.dense_rank += order_mask.RowIsValid(entry, begin_offset);
      }
    } else {
      // Count the ragged bits at the start of the partition
      if (begin_offset) {
        const auto entry = order_mask.GetValidityEntry(begin_idx);
        for (; begin_offset < order_mask.BITS_PER_VALUE; ++begin_offset) {
          state.dense_rank += order_mask.RowIsValid(entry, begin_offset);
          ++order_begin;
        }
        ++begin_idx;
      }

      // Count the the aligned bits.
      ValidityMask tail_mask(order_mask.GetData() + begin_idx,
                             end_idx - begin_idx);
      state.dense_rank += tail_mask.CountValid(order_end - order_begin);
    }
  }

  for (idx_t i = 0; i < count; ++i, ++row_idx) {
    if (partition_begin[i] == row_idx) {
      state.dense_rank = 1;
    } else if (peer_begin[i] == row_idx) {
      state.dense_rank++;
    }
    rdata.WriteValue(NumericCast<int64_t>(state.dense_rank));
  }

  // Remember where we left off
  state.row_idx = row_idx;
}

WindowFunction DenseRankFun::GetFunction() {
  WindowFunction fun(
    {}, LogicalType::BIGINT, ExpressionType::WINDOW_RANK_DENSE, nullptr,
    WindowRankingExecutor::GetBounds<PARTITION_BEGIN, PEER_BEGIN>, nullptr,
    WindowRankingExecutor::GetGlobal<WindowOrderIndex::Use::RANK_PEERS>,
    DenseRankLocal, nullptr, nullptr, DenseRankData);
  fun.SetCanOrderBy(false);
  StreamConstant<int64_t(1)>(fun);
  return fun;
}

//===--------------------------------------------------------------------===//
// Percent Rank
//===--------------------------------------------------------------------===//
static inline double PercentRank(const idx_t begin, const idx_t end,
                                 const uint64_t rank) {
  if (end <= begin + 1) {
    return 0;
  }
  const auto denom = static_cast<double>(NumericCast<int64_t>(end - begin - 1));
  return ((double)rank - 1) / denom;
}

static void PercentRankData(ExecutionContext& context, DataChunk& eval_chunk,
                            DataChunk& bounds, Vector& result, idx_t row_idx,
                            OperatorSinkInput& sink) {
  auto& gstate = downCast<WindowRankingGlobalState>(sink.global_state);
  const WindowRankingRange range(bounds, gstate);
  auto rdata = FlatVector::Writer<double>(result, bounds.size());
  ForEachRank(gstate, range, bounds, row_idx, [&](idx_t i, idx_t rank) {
    rdata.WriteValue(PercentRank(range.begin[i], range.End(i), rank));
  });
}

WindowFunction PercentRankFun::GetFunction() {
  auto fun =
    WindowRankingExecutor::Create<WindowOrderIndex::Use::RANK_PEERS,
                                  PARTITION_BEGIN, PARTITION_END, PEER_BEGIN>(
      Name, LogicalType::DOUBLE, ExpressionType::WINDOW_PERCENT_RANK,
      PercentRankData);
  StreamConstant<0.0>(fun);
  return fun;
}

//===--------------------------------------------------------------------===//
// Cume Dist
//===--------------------------------------------------------------------===//
static inline double CumeDist(const idx_t begin, const idx_t end,
                              const idx_t peer_end) {
  if (end <= begin) {
    return 0;
  }
  const auto denom = static_cast<double>(NumericCast<int64_t>(end - begin));
  const auto num_begin = std::max(peer_end, begin);
  const auto num = static_cast<double>(num_begin - begin);
  return num / denom;
}

static void CumeDistData(ExecutionContext& context, DataChunk& eval_chunk,
                         DataChunk& bounds, Vector& result, idx_t row_idx,
                         OperatorSinkInput& sink) {
  auto& gstate = downCast<WindowRankingGlobalState>(sink.global_state);
  const auto count = bounds.size();
  const WindowRankingRange range(bounds, gstate);
  auto rdata = FlatVector::Writer<double>(result, count);
  if (gstate.arg_order) {
    for (idx_t i = 0; i < count; ++i) {
      const auto begin = range.begin[i];
      const auto end = range.End(i);
      rdata.WriteValue(CumeDist(
        begin, end, gstate.arg_order->PeerEnd(begin, end, row_idx + i)));
    }
    return;
  }
  auto peer_end = FlatVector::GetData<const idx_t>(bounds.data[PEER_END]);
  for (idx_t i = 0; i < count; ++i) {
    const auto end = range.End(i);
    // Clamp the peer end to the frame
    rdata.WriteValue(CumeDist(range.begin[i], end, std::min(peer_end[i], end)));
  }
}

WindowFunction CumeDistFun::GetFunction() {
  // Not streamable?
  return WindowRankingExecutor::Create<WindowOrderIndex::Use::RANK_PEERS,
                                       PARTITION_BEGIN, PARTITION_END,
                                       PEER_END>(
    Name, LogicalType::DOUBLE, ExpressionType::WINDOW_CUME_DIST, CumeDistData);
}

}  // namespace duckdb
