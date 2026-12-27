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

#pragma once

#include "iresearch/common/enums/window_aggregation_mode.hpp"
#include "iresearch/function/window/window_aggregator.hpp"

namespace duckdb {

class WindowCountAggregator : public WindowAggregator {
 public:
  static bool IsCount(const BoundAggregateFunction& function);
  static bool CanAggregate(const BoundWindowExpression& wexpr,
                           WindowAggregationMode mode);

  WindowCountAggregator(const BoundWindowExpression& wexpr,
                        WindowSharedExpressions& shared);

  std::unique_ptr<GlobalSinkState> GetGlobalState(
    ClientContext& client, idx_t group_count,
    const ValidityMask& partition_mask) const final;
  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context, const GlobalSinkState& gstate) const final;

  void Sink(ExecutionContext& context, DataChunk& sink_chunk,
            DataChunk& coll_chunk, idx_t input_idx,
            optional_ptr<SelectionVector> filter_sel, idx_t filtered,
            OperatorSinkInput& sink) final;
  void Finalize(ExecutionContext& context, CollectionPtr collection,
                const FrameStats& stats, OperatorSinkInput& sink) final;

  void Evaluate(ExecutionContext& context, const DataChunk& bounds,
                Vector& result, idx_t count, idx_t row_idx,
                OperatorSinkInput& sink) const final;
};

}  // namespace duckdb
