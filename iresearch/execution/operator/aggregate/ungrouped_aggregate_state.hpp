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

#include <absl/base/optimization.h>

#include "iresearch/common/arena_containers/arena_vector.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/utils/pairwise_merge.hpp"

namespace duckdb {

struct LocalUngroupedAggregateState;

struct ABSL_CACHELINE_ALIGNED UngroupedAggregateState {
  UngroupedAggregateState(Allocator& allocator,
                          std::shared_ptr<TupleDataLayout> layout);
  ~UngroupedAggregateState();

  bool CombinesQuickly() const {
    return arena.AllocationSize() - taken_bytes <= DEFAULT_BLOCK_ALLOC_SIZE;
  }
  void Combine(UngroupedAggregateState& other);

 public:
  std::shared_ptr<TupleDataLayout> layout;
  ArenaAllocator arena;
  idx_t taken_bytes = 0;
  //! The aggregate values
  data_ptr_t row;
  //! Counts (used for verification)
  arena_vector<idx_t> counts;
};

struct GlobalUngroupedAggregateState {
 public:
  GlobalUngroupedAggregateState(
    Allocator& client_allocator,
    const std::vector<std::unique_ptr<Expression>>& aggregates);

  //! Client allocator
  Allocator& client_allocator;
  std::shared_ptr<TupleDataLayout> layout;
  irs::PartMerge<UngroupedAggregateState> merge;
  //! The global aggregate state
  std::unique_ptr<UngroupedAggregateState> state;

 public:
  std::unique_ptr<UngroupedAggregateState> CreateState() const {
    return std::make_unique<UngroupedAggregateState>(client_allocator, layout);
  }
  void Combine(LocalUngroupedAggregateState& other);
  void Finalize(DataChunk& result, idx_t column_offset = 0);
};

struct LocalUngroupedAggregateState {
 public:
  explicit LocalUngroupedAggregateState(GlobalUngroupedAggregateState& gstate);

  //! The local aggregate state
  std::unique_ptr<UngroupedAggregateState> state;
  //! Reusable flat state-pointer vector for generic update callbacks
  Vector repeated_state_vector;

 public:
  void Sink(DataChunk& payload_chunk, idx_t payload_idx, idx_t aggr_idx,
            idx_t count);
};

struct UngroupedAggregateExecuteState {
 public:
  UngroupedAggregateExecuteState(
    ClientContext& context,
    const std::vector<std::unique_ptr<Expression>>& aggregates,
    const std::vector<LogicalType>& child_types);

  //! The set of aggregates
  const std::vector<std::unique_ptr<Expression>>& aggregates;
  //! The executor
  ExpressionExecutor child_executor;
  //! The payload chunk, containing all the Vectors for the aggregates
  DataChunk aggregate_input_chunk;
  std::vector<idx_t> written_columns;
  //! Aggregate filter data set
  AggregateFilterDataSet filter_set;

 public:
  void Sink(LocalUngroupedAggregateState& state, DataChunk& input);
  void Reset();
};

}  // namespace duckdb
