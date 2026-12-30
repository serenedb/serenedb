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

class WindowCustomAggregator : public WindowAggregator {
 public:
  static bool CanAggregate(const BoundWindowExpression& wexpr,
                           WindowAggregationMode mode);

  WindowCustomAggregator(const BoundWindowExpression& wexpr,
                         WindowSharedExpressions& shared)
    : WindowAggregator(wexpr, shared) {}

  std::unique_ptr<GlobalSinkState> GetGlobalState(
    ClientContext& context, idx_t group_count,
    const ValidityMask& partition_mask) const override;
  void Finalize(ExecutionContext& context, CollectionPtr collection,
                const FrameStats& stats, OperatorSinkInput& sink) override;

  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context, const GlobalSinkState& gstate) const override;
  void Evaluate(ExecutionContext& context, const DataChunk& bounds,
                Vector& result, idx_t count, idx_t row_idx,
                OperatorSinkInput& sink) const override;
};

}  // namespace duckdb
