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

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/function/aggregate_state.hpp"
#include "iresearch/function/function.hpp"

namespace duckdb {

struct ClusteredAggr;

class ArenaAllocator;
struct AggregateObject;
struct AggregateFilterData;
struct AggregateFilterDataSet;
class DataChunk;
class TupleDataLayout;
struct SelectionVector;
class StringHeap;
struct UnifiedVectorFormat;

struct RowOperationsState {
  explicit RowOperationsState(ArenaAllocator& allocator)
    : allocator(allocator) {}

  ArenaAllocator& allocator;
  std::unique_ptr<Vector> addresses;  // Re-usable vector for row_aggregate.cpp
  //! Per-aggregate slots in which the aggregates can cache state across
  //! finalize calls
  std::vector<std::unique_ptr<FunctionLocalState>> local_states;
};

// RowOperations contains a set of operations that operate on data using a
// TupleDataLayout
struct RowOperations {
  //===--------------------------------------------------------------------===//
  // Aggregation Operators
  //===--------------------------------------------------------------------===//
  //! initialize - unaligned addresses
  static void InitializeStates(TupleDataLayout& layout, Vector& addresses,
                               const SelectionVector& sel, idx_t count);
  //! destructor - unaligned addresses, updated
  static void DestroyStates(RowOperationsState& state,
                            const TupleDataLayout& layout, Vector& addresses);
  //! update - aligned addresses
  static void UpdateStates(
    RowOperationsState& state, AggregateObject& aggr, Vector& addresses,
    DataChunk& payload, idx_t arg_idx,
    optional_ptr<const ClusteredAggr> clustered = nullptr);
  //! filtered update - aligned addresses
  static void UpdateFilteredStates(RowOperationsState& state,
                                   AggregateFilterData& filter_data,
                                   AggregateObject& aggr, Vector& addresses,
                                   DataChunk& payload, idx_t arg_idx);
  //! clustered update loop shared by grouped and perfect aggregate hash tables
  static void UpdateStatesClustered(RowOperationsState& state,
                                    std::span<AggregateObject> aggregates,
                                    AggregateFilterDataSet* filter_set,
                                    const std::vector<idx_t>* filter,
                                    Vector& addresses, DataChunk& payload,
                                    ClusteredAggr& clustered,
                                    bool skip_addresses);
  //! combine - unaligned addresses, updated
  static void CombineStates(RowOperationsState& state, TupleDataLayout& layout,
                            Vector& sources, Vector& targets,
                            AggregateCombineType combine_type =
                              AggregateCombineType::ALLOW_DESTRUCTIVE);
  //! finalize - unaligned addresses, updated
  static void FinalizeStates(RowOperationsState& state,
                             const TupleDataLayout& layout, Vector& addresses,
                             DataChunk& result, idx_t aggr_idx);
  static void FinalizeState(RowOperationsState& state,
                            const TupleDataLayout& layout, Vector& addresses,
                            idx_t aggr_idx, Vector& result);
};

}  // namespace duckdb
