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

#include "server/function/window/aggregation_mode.hpp"
#include "server/function/window/aggregator/aggregator.hpp"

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
  void KeepMasked(GlobalSinkState& gstate, idx_t begin, idx_t end) const final;
  void Finalize(ExecutionContext& context, CollectionPtr collection,
                const FrameStats& stats, OperatorSinkInput& sink) final;

  void Evaluate(ExecutionContext& context, const DataChunk& bounds,
                Vector& result, idx_t count, idx_t row_idx,
                OperatorSinkInput& sink) const final;
};

}  // namespace duckdb
