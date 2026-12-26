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

#include "iresearch/execution/physical_operator_states.hpp"

namespace duckdb {

class Sort;
class TupleDataLayout;
struct BoundOrderByNode;
struct ProgressData;
class SortedRun;
enum class SortKeyType : uint8_t;
class TaskScheduler;

class SortedRunMerger {
  friend class SortedRunMergerLocalState;
  friend class SortedRunMergerGlobalState;

 public:
  SortedRunMerger(const Sort& sort,
                  std::vector<std::unique_ptr<SortedRun>>&& sorted_runs,
                  idx_t partition_size, bool external, bool is_index_sort,
                  idx_t memory_budget);
  ~SortedRunMerger();

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const;
  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           OperatorSourceInput& input) const;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const;
  //! Whether all partitions have been scanned
  bool IsFinished(GlobalSourceState& gstate) const;

 public:
  //===--------------------------------------------------------------------===//
  // Non-Standard Interface
  //===--------------------------------------------------------------------===//
  SourceResultType MaterializeSortedRun(ExecutionContext& context,
                                        OperatorSourceInput& input) const;
  std::unique_ptr<SortedRun> GetSortedRun(GlobalSourceState& global_state);

 private:
  TaskScheduler& scheduler;

 public:
  const Sort& sort;
  std::vector<std::unique_ptr<SortedRun>> sorted_runs;
  const idx_t total_count;

  const idx_t partition_size;
  const bool external;
  const bool is_index_sort;
  const idx_t memory_budget;
};

}  // namespace duckdb
