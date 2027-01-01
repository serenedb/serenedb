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

#pragma once

#include <algorithm>
#include <memory>
#include <optional>
#include <utility>

#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/window/executor.hpp"
#include "server/function/window/order_index.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

class WindowRankingGlobalState : public WindowExecutorGlobalState {
 public:
  WindowRankingGlobalState(ClientContext& client,
                           const WindowExecutor& executor, idx_t payload_count,
                           const ValidityMask& partition_mask,
                           const ValidityMask& order_mask,
                           WindowOrderIndex::Use use);

  //! Use framing instead of partitions (ORDER BY arguments)
  const bool use_framing;

  //! The rows in the order of the ORDER BY arguments
  std::unique_ptr<WindowOrderIndex> arg_order;
};

class WindowRankingLocalState : public WindowExecutorLocalState {
 public:
  WindowRankingLocalState(ExecutionContext& context,
                          const WindowRankingGlobalState& gstate);

  //! Accumulate the secondary sort values
  static void Sinker(ExecutionContext& context, DataChunk& sink_chunk,
                     DataChunk& coll_chunk, idx_t input_idx,
                     OperatorSinkInput& sink);
  //! Finish the sinking and prepare to scan
  static void Finalizer(ExecutionContext& context, CollectionPtr collection,
                        OperatorSinkInput& sink);

  //! The optional sorting state for secondary sorts
  std::optional<WindowIndexSort::Local> local_order;
};

struct WindowRankingExecutor {
  template<WindowBounds... BOUNDS>
  static void GetBounds(WindowBoundsSet& required,
                        const BoundWindowExpression& wexpr) {
    (RequireBound(required, wexpr, BOUNDS), ...);
  }

  static void GetSharing(WindowExecutor& executor,
                         WindowSharedExpressions& shared);

  template<WindowOrderIndex::Use USE>
  static std::unique_ptr<GlobalSinkState> GetGlobal(
    ClientContext& client, const WindowExecutor& executor,
    const idx_t payload_count, const ValidityMask& partition_mask,
    const ValidityMask& order_mask) {
    return std::make_unique<WindowRankingGlobalState>(
      client, executor, payload_count, partition_mask, order_mask, USE);
  }

  static std::unique_ptr<LocalSinkState> GetLocal(
    ExecutionContext& context, const GlobalSinkState& gstate);

  template<WindowOrderIndex::Use USE, WindowBounds... BOUNDS>
  static WindowFunction Create(Identifier name, const LogicalType& type,
                               ExpressionType window_enum,
                               window_evaluate_function_t evaluate) {
    return WindowFunction(std::move(name), {}, type, window_enum, nullptr,
                          GetBounds<BOUNDS...>, GetSharing, GetGlobal<USE>,
                          GetLocal, WindowRankingLocalState::Sinker,
                          WindowRankingLocalState::Finalizer, evaluate);
  }

 private:
  static void RequireBound(WindowBoundsSet& required,
                           const BoundWindowExpression& wexpr,
                           WindowBounds bound);
};

struct WindowRankingRange {
  WindowRankingRange(const DataChunk& bounds,
                     const WindowRankingGlobalState& gstate)
    : begin(FlatVector::GetData<const idx_t>(
        bounds.data[gstate.use_framing ? FRAME_BEGIN : PARTITION_BEGIN])),
      end(FlatVector::GetData<const idx_t>(
        bounds.data[gstate.use_framing ? FRAME_END : PARTITION_END])) {}

  idx_t End(idx_t i) const { return std::max(begin[i], end[i]); }

  const idx_t* begin;
  const idx_t* end;
};

}  // namespace duckdb
