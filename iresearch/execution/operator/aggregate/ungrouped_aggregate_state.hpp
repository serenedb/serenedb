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

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/utils/cache_line.hpp"
#include "iresearch/utils/pairwise_merge.hpp"
#include "iresearch/utils/weighted_part.hpp"

namespace duckdb {

struct LocalUngroupedAggregateState;

struct ABSL_CACHELINE_ALIGNED UngroupedAggregateState {
  UngroupedAggregateState(
    Allocator& allocator,
    std::shared_ptr<const std::vector<AggregateObject>> aggregate_objects);
  ~UngroupedAggregateState();

  void Combine(UngroupedAggregateState& other);

 public:
  //! The aggregates, shared with the operator
  std::shared_ptr<const std::vector<AggregateObject>> aggregates;
  //! The memory the aggregate values point into
  ArenaAllocator arena;
  //! The same of the states combined into this one
  std::vector<ArenaAllocator> combined_arenas;
  //! The memory of the pointers, the counts and the aggregate values
  std::unique_ptr<irs::CacheLine[]> owned_data;
  //! The aggregate values
  data_ptr_t* aggregate_data;
  //! Counts (used for verification)
  idx_t* counts;
};

struct GlobalUngroupedAggregateState {
 public:
  GlobalUngroupedAggregateState(
    Allocator& client_allocator,
    std::shared_ptr<const std::vector<AggregateObject>> aggregates)
    : client_allocator(client_allocator), aggregates(std::move(aggregates)) {}

  //! Client allocator
  Allocator& client_allocator;
  //! The aggregates, shared with the operator
  std::shared_ptr<const std::vector<AggregateObject>> aggregates;
  //! Merges the states of the threads
  irs::PairwiseMerge<irs::WeightedPart<UngroupedAggregateState>> merge;
  //! The merged state, set by Finalize
  std::unique_ptr<UngroupedAggregateState> state;

 public:
  std::unique_ptr<UngroupedAggregateState> CreateState() const {
    return std::make_unique<UngroupedAggregateState>(client_allocator,
                                                     aggregates);
  }
  void Combine(LocalUngroupedAggregateState& other);
  void Finalize(DataChunk& result, idx_t column_offset = 0);
};

struct LocalUngroupedAggregateState {
 public:
  explicit LocalUngroupedAggregateState(
    const GlobalUngroupedAggregateState& gstate);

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
    const std::vector<AggregateObject>& aggregate_objects,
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
