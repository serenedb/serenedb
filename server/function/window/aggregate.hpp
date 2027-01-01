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
#include "server/function/window/executor.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

class WindowAggregateExecutor : public WindowExecutor {
 public:
  WindowAggregateExecutor(BoundWindowExpression& wexpr, ClientContext& client,
                          WindowSharedExpressions& shared);

  void Sink(ExecutionContext& context, DataChunk& sink_chunk,
            DataChunk& coll_chunk, const idx_t input_idx,
            OperatorSinkInput& sink) const override;
  void Finalize(ExecutionContext& context, CollectionPtr collection,
                OperatorSinkInput& sink) const override;

  std::unique_ptr<GlobalSinkState> GetGlobalState(
    ClientContext& client, const idx_t payload_count,
    const ValidityMask& partition_mask,
    const ValidityMask& order_mask) const override;
  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context, const GlobalSinkState& gstate) const override;

  const WindowAggregationMode mode;
  const std::unique_ptr<BoundWindowExpression> without_distinct;

  // aggregate computation algorithm
  std::unique_ptr<WindowAggregator> aggregator;

  // FILTER reference expression in sink_chunk
  std::unique_ptr<Expression> filter_ref;

 protected:
  void EvaluateInternal(ExecutionContext& context, DataChunk& eval_chunk,
                        DataChunk& bounds, Vector& result, idx_t row_idx,
                        OperatorSinkInput& sink) const override;
};

}  // namespace duckdb
