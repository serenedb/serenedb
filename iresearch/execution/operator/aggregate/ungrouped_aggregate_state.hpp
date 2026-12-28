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

#include <span>

#include "iresearch/common/atomic.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"

namespace duckdb {

struct DistinctAggregateData;
struct LocalUngroupedAggregateState;

struct UngroupedAggregateState {
  UngroupedAggregateState() = default;
  explicit UngroupedAggregateState(
    std::span<const std::unique_ptr<Expression>> aggregate_expressions);
  UngroupedAggregateState(const UngroupedAggregateState& global_state);
  ~UngroupedAggregateState();

  void Move(UngroupedAggregateState& other);

 public:
  //! The aggregate values
  std::vector<std::unique_ptr<data_t[]>> aggregate_data;
  //! The bind data
  std::vector<std::unique_ptr<FunctionData>> bind_data;
  //! Copies of aggregate functions (owns the callbacks and state size)
  std::vector<BoundAggregateFunction> functions;
  //! Aggregate types (distinct vs non-distinct)
  std::vector<AggregateType> aggregate_types;
  //! Number of arguments per aggregate (children count)
  std::vector<idx_t> argument_counts;
  //! Counts (used for verification)
  //! Note: these are either thread-local, or only modified while holding the
  //! global state's lock
  std::unique_ptr<idx_t[]> counts;
};

struct GlobalUngroupedAggregateState {
 public:
  GlobalUngroupedAggregateState(
    Allocator& client_allocator,
    std::span<const std::unique_ptr<Expression>> aggregates)
    : client_allocator(client_allocator),
      allocator(client_allocator),
      state(aggregates) {}
  ~GlobalUngroupedAggregateState();

  mutable absl::Mutex lock;
  //! Client allocator
  Allocator& client_allocator;
  //! Global arena allocator
  ArenaAllocator allocator;
  //! Allocator pool
  mutable std::vector<std::unique_ptr<ArenaAllocator>> stored_allocators;
  //! The global aggregate state
  UngroupedAggregateState state;

 public:
  void Combine(LocalUngroupedAggregateState& other);
  void CombineDistinct(LocalUngroupedAggregateState& other,
                       DistinctAggregateData& distinct_data);
  void Finalize(DataChunk& result, idx_t column_offset = 0);

 private:
  struct PendingState {
    PendingState* next = nullptr;
    std::unique_ptr<ArenaAllocator> allocator;
    UngroupedAggregateState state;
  };

  void MergePending();

  std::atomic<PendingState*> pending{nullptr};
};

struct LocalUngroupedAggregateState {
 public:
  explicit LocalUngroupedAggregateState(GlobalUngroupedAggregateState& gstate);

  std::unique_ptr<ArenaAllocator> owned_allocator;
  //! Local arena allocator
  ArenaAllocator& allocator;
  //! The local aggregate state
  UngroupedAggregateState state;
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
    std::span<const LogicalType> child_types);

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
