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
#include "iresearch/common/sorting/sort_projection_column.hpp"
#include "iresearch/execution/physical_operator_states.hpp"
#include "iresearch/execution/progress_data.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"

namespace duckdb {

class SortLocalSinkState;
class SortGlobalSinkState;

class SortLocalSourceState;
class SortGlobalSourceState;

class SortedRun;
class SortedRunScanState;

class SortedRunMerger;
class SortedRunMergerLocalState;
class SortedRunMergerGlobalState;

class TupleDataLayout;
class ColumnDataCollection;

//! Class that sorts the data, follows the PhysicalOperator interface
class Sort {
  friend class SortLocalSinkState;
  friend class SortGlobalSinkState;

  friend class SortLocalSourceState;
  friend class SortGlobalSourceState;

  friend class SortedRun;
  friend class SortedRunScanState;

  friend class SortedRunMerger;
  friend class SortedRunMergerLocalState;
  friend class SortedRunMergerGlobalState;

 public:
  Sort(ClientContext& client_context, std::span<const BoundOrderByNode> orders,
       std::span<const LogicalType> input_types,
       std::vector<idx_t> projection_map, bool is_index_sort = false);

 public:
  //! The client context
  ClientContext& client_context;

 private:
  //! Key orders, expressions, and layout
  std::unique_ptr<Expression> create_sort_key;
  std::unique_ptr<Expression> decode_sort_key;
  std::shared_ptr<TupleDataLayout> key_layout;

  //! Projection map and payload layout (columns that also appear as key
  //! eliminated)
  std::vector<idx_t> payload_projection_map;
  std::shared_ptr<TupleDataLayout> payload_layout;

  //! Mapping from key/payload layouts to output columns
  std::vector<idx_t> input_projection_map;
  std::vector<SortProjectionColumn> output_projection_columns;

  //! Whether to force an approximate sort
  bool is_index_sort;

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const;
  SinkFinalizeType Finalize(ClientContext& context,
                            OperatorSinkFinalizeInput& input) const;
  ProgressData GetSinkProgress(ClientContext& context, GlobalSinkState& gstate,
                               const ProgressData source_progress) const;
  //! The number of tuples that have been sorted so far
  idx_t GetSortedCount(GlobalSinkState& gstate) const;
  //! Sink progress of a sort: half of the effort is sinking, half is sorting
  //! the sunk tuples
  static ProgressData GetSinkProgress(const ProgressData& source_progress,
                                      idx_t sorted_count, idx_t sunk_count,
                                      MonotonicProgress& monotonic_progress);

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context, GlobalSinkState& sink) const;
  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           OperatorSourceInput& input) const;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const;

 public:
  //===--------------------------------------------------------------------===//
  // Non-Standard Interface
  //===--------------------------------------------------------------------===//
  SourceResultType MaterializeColumnData(ExecutionContext& context,
                                         OperatorSourceInput& input) const;
  std::unique_ptr<ColumnDataCollection> GetColumnData(
    OperatorSourceInput& input) const;

  SourceResultType MaterializeSortedRun(ExecutionContext& context,
                                        OperatorSourceInput& input) const;
  std::unique_ptr<SortedRun> GetSortedRun(GlobalSourceState& global_state);
};

}  // namespace duckdb
