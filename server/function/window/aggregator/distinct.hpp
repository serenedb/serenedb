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

#include "server/function/window/aggregator/aggregator.hpp"

namespace duckdb {

class WindowDistinctAggregator : public WindowAggregator {
 public:
  static bool CanAggregate(const BoundWindowExpression& wexpr);

  WindowDistinctAggregator(const BoundWindowExpression& wexpr,
                           WindowSharedExpressions& shared,
                           ClientContext& client);

  // Build
  std::unique_ptr<GlobalSinkState> GetGlobalState(
    ClientContext& client, idx_t group_count,
    const ValidityMask& partition_mask) const override;
  void Sink(ExecutionContext& context, DataChunk& sink_chunk,
            DataChunk& coll_chunk, idx_t input_idx,
            optional_ptr<SelectionVector> filter_sel, idx_t filtered,
            OperatorSinkInput& sink) override;
  void Finalize(ExecutionContext& context, CollectionPtr collection,
                const FrameStats& stats, OperatorSinkInput& sink) override;

  // Evaluate
  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context, const GlobalSinkState& gstate) const override;
  void Evaluate(ExecutionContext& context, const DataChunk& bounds,
                Vector& result, idx_t count, idx_t row_idx,
                OperatorSinkInput& sink) const override;

  //! Context for sorting
  ClientContext& context;
  const bool counts_links;
};

}  // namespace duckdb
