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
// Row Number
//===--------------------------------------------------------------------===//
class WindowRowNumberStreamingState : public WindowExecutorStreamingState {
 public:
  void Evaluate(const idx_t count, Vector& result) {
    const auto results = FlatVector::GetDataMutable<int64_t>(result);
    const auto first = next_row_number;
    for (idx_t i = 0; i < count; ++i) {
      results[i] = first + static_cast<int64_t>(i);
    }
    next_row_number += static_cast<int64_t>(count);
  }

 private:
  int64_t next_row_number = 1;
};

static void RowNumberData(ExecutionContext& context, DataChunk& eval_chunk,
                          DataChunk& bounds, Vector& result, idx_t row_idx,
                          OperatorSinkInput& sink) {
  auto& gstate = downCast<WindowRankingGlobalState>(sink.global_state);
  const auto count = bounds.size();
  const WindowRankingRange range(bounds, gstate);
  auto rdata = FlatVector::Writer<int64_t>(result, count);
  const auto write = [&](idx_t row_number) {
    rdata.WriteValue(UnsafeNumericCast<int64_t>(row_number));
  };
  if (gstate.arg_order) {
    for (idx_t i = 0; i < count; ++i) {
      // Row numbers are unique ranks
      write(gstate.arg_order->Rank(range.begin[i], range.end[i], row_idx + i));
    }
  } else if (gstate.use_framing) {
    for (idx_t i = 0; i < count; ++i) {
      const auto begin = range.begin[i];
      write(std::max(begin, std::min(row_idx + i, range.end[i])) - begin + 1);
    }
  } else {
    for (idx_t i = 0; i < count; ++i) {
      write(row_idx + i - range.begin[i] + 1);
    }
  }
}

WindowFunction RowNumberFun::GetFunction() {
  auto fun = WindowRankingExecutor::Create<WindowOrderIndex::Use::RANK_ROWS,
                                           PARTITION_BEGIN>(
    Name, LogicalType::BIGINT, ExpressionType::WINDOW_ROW_NUMBER,
    RowNumberData);
  fun.SetCanStreamCallback(
    [](ClientContext&, const BoundWindowExpression&, idx_t) { return true; });
  fun.SetStreamingStateCallback(
    [](ClientContext&, DataChunk&, const BoundWindowExpression&)
      -> std::unique_ptr<WindowExecutorStreamingState> {
      return std::make_unique<WindowRowNumberStreamingState>();
    });
  fun.SetStreamingDataCallback([](ExecutionContext&, DataChunk& input,
                                  DataChunk&, Vector& result,
                                  WindowExecutorStreamingState& state) {
    downCast<WindowRowNumberStreamingState>(state).Evaluate(input.size(),
                                                            result);
  });
  return fun;
}

//===--------------------------------------------------------------------===//
// Ntile
//===--------------------------------------------------------------------===//
// NTILE is just scaled ROW_NUMBER
static void NtileData(ExecutionContext& context, DataChunk& eval_chunk,
                      DataChunk& bounds, Vector& result, idx_t row_idx,
                      OperatorSinkInput& sink) {
  auto& gstate = downCast<WindowRankingGlobalState>(sink.global_state);
  const auto count = bounds.size();
  // With secondary sorts, we restrict to the frame boundaries, but everything
  // else should compute the same.
  const WindowRankingRange range(bounds, gstate);
  auto rdata = FlatVector::Writer<int64_t>(result, count);
  const auto ntile_idx = gstate.executor.child_idx[0];
  WindowInputExpression ntile_col(eval_chunk, ntile_idx);
  for (idx_t i = 0; i < count; ++i, ++row_idx) {
    if (ntile_col.CellIsNull(i)) {
      rdata.WriteNull();
    } else {
      auto n_param = ntile_col.GetCell<int64_t>(i);
      if (n_param < 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_ARGUMENT_FOR_NTILE),
          ERR_MSG("Argument for ntile must be greater than zero"));
      }
      const auto begin = range.begin[i];
      const auto end = range.End(i);
      // With thanks from SQLite's ntileValueFunc()
      auto n_total = NumericCast<int64_t>(end - begin);
      if (n_total == 0) {
        rdata.WriteNull();
        continue;
      }
      // more groups allowed than we have values: every entry gets its own
      n_param = std::min(n_param, n_total);
      int64_t n_size = (n_total / n_param);
      // find the row idx within the group
      idx_t partition_idx = 0;
      if (gstate.arg_order) {
        partition_idx = std::min(
          gstate.arg_order->Rank(begin, end, row_idx) - 1, idx_t(n_total - 1));
      } else {
        const auto frame_row_idx =
          std::min(std::max(begin, row_idx), idx_t(end - 1));
        partition_idx = frame_row_idx - begin;
      }
      auto adjusted_row_idx = NumericCast<int64_t>(partition_idx);

      // now compute the ntile
      int64_t n_large = n_total - n_param * n_size;
      int64_t i_small = n_large * (n_size + 1);
      int64_t result_ntile;

      D_ASSERT((n_large * (n_size + 1) + (n_param - n_large) * n_size) ==
               n_total);

      if (adjusted_row_idx < i_small) {
        result_ntile = 1 + adjusted_row_idx / (n_size + 1);
      } else {
        result_ntile = 1 + n_large + (adjusted_row_idx - i_small) / n_size;
      }
      // result has to be between [1, NTILE]
      D_ASSERT(result_ntile >= 1 && result_ntile <= n_param);
      rdata.WriteValue(result_ntile);
    }
  }
}

WindowFunction NtileFun::GetFunction() {
  auto fun = WindowRankingExecutor::Create<WindowOrderIndex::Use::RANK_ROWS,
                                           PARTITION_BEGIN, PARTITION_END>(
    Name, LogicalType::BIGINT, ExpressionType::WINDOW_NTILE, NtileData);
  fun.GetSignature().AddParameter("num_buckets", LogicalType::BIGINT);
  return fun;
}

}  // namespace duckdb
