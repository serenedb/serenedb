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

#include <span>

#include "iresearch/types/statistics/hyperloglog.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/cte/recursive.hpp"
#include "server/execution/cte/recursive_scheduling.hpp"
#include "server/execution/pipeline/executor.hpp"

namespace duckdb {

//! Epoch-stable secondary index over a proper subset of USING KEY columns.
class RecursiveCTEPartialKeyIndex {
 public:
  struct Entry {
    hash_t hash;
    data_ptr_t address;
    idx_t next;
  };

  RecursiveCTEPartialKeyIndex(Allocator& allocator,
                              std::span<const LogicalType> full_key_types,
                              std::vector<idx_t> key_indices);

  //! Key and address selections can differ when addresses have already been
  //! compacted.
  void AddGroups(DataChunk& full_keys, const SelectionVector& key_selection,
                 Vector& group_addresses,
                 const SelectionVector& address_selection, idx_t group_count);
  idx_t GetHead(hash_t hash) const { return heads[hash & (heads.size() - 1)]; }
  const Entry& GetEntry(idx_t entry_idx) const { return entries[entry_idx]; }
  idx_t Count() const { return entries.size(); }
  idx_t SizeInBytes() const;

  std::vector<idx_t> key_indices;

 private:
  void Resize(idx_t capacity);

  DataChunk partial_keys;
  DataChunk selected_keys;
  Vector hashes;
  irs::TrackedVector<idx_t> heads;
  irs::TrackedVector<Entry> entries;
};

//! The source state of a recursive CTE - tracks the rows emitted to estimate
//! the progress, as the number of recursive iterations is not known up front
class RecursiveCTEGlobalSourceState : public GlobalSourceState {
 public:
  void StartIteration(idx_t row_count);
  void StartFinalDrain(idx_t row_count);
  void AddEmittedRows(idx_t row_count) {
    emitted_rows.fetch_add(row_count, std::memory_order_relaxed);
  }
  void Finish() { finished.store(true, std::memory_order_relaxed); }
  ProgressData GetProgress();

 private:
  std::atomic<idx_t> emitted_rows{0};
  std::atomic<bool> finished{false};
  //! Protects the iteration statistics, which are updated once per iteration
  absl::Mutex iteration_lock;
  //! Whether the final state of a USING KEY recursion is being emitted (its
  //! size is then known)
  bool draining = false;
  idx_t iterations = 0;
  //! Rows of the first, the current and the previous iteration
  idx_t anchor_rows = 0;
  idx_t iteration_rows = 0;
  idx_t previous_iteration_rows = 0;
  //! Rows emitted before the current iteration started
  idx_t iteration_start_rows = 0;
  MonotonicProgress progress;
};

//! The part of the recursion every mode shares: the operator, the scheduler and
//! the metrics of one invocation. RecursiveCTEUnionState and
//! RecursiveCTEKeyedState own the state of their mode and implement the sink
//! and source sides of the operator on top of it.
class RecursiveCTEState : public GlobalSinkState {
 public:
  RecursiveCTEState(ClientContext& context, const PhysicalRecursiveCTE& op);
  ~RecursiveCTEState() override;

  //! Sink side of the operator in this mode; the local state is private to the
  //! mode's source file
  virtual std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const = 0;
  virtual SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                              OperatorSinkInput& input) = 0;
  virtual SinkCombineResultType Combine(ExecutionContext& context,
                                        OperatorSinkCombineInput& input) = 0;
  virtual SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) = 0;
  //! Frontier the recursive member scans in the current iteration
  virtual const ColumnDataCollection& CurrentInputTable() const = 0;
  //! Rows and chunks of the recurring state the member can scan in the current
  //! iteration
  virtual idx_t RecurringStateRows() const = 0;
  virtual idx_t RecurringStateChunks() const = 0;
  idx_t CurrentInputCount() const { return CurrentInputTable().Count(); }

  void RecordSinkMetrics(idx_t wait_ns, idx_t work_ns, idx_t rows) {
    metrics.RecordSink(wait_ns, work_ns, rows);
  }
  template<typename Work>
  void UpdateOutput(idx_t rows, Work&& work) {
    Stopwatch watch(metrics.Enabled());
    absl::MutexLock guard(intermediate_table_lock);
    const auto wait_ns = watch.Lap();
    work();
    if (metrics.Enabled()) {
      RecordSinkMetrics(wait_ns, watch.Lap(), rows);
    }
  }

  const PhysicalRecursiveCTE& GetOperator() const { return op; }
  RecursiveCTEMetrics& GetMetrics() { return metrics; }
  const RecursiveCTEMetrics& GetMetrics() const { return metrics; }
  RecursiveCTEEpochMetrics& GetEpochMetrics() {
    D_ASSERT(epoch_metrics);
    return *epoch_metrics;
  }
  RecursiveCTESchedulerState& GetScheduler() { return scheduler; }
  const RecursiveCTESchedulerState& GetScheduler() const { return scheduler; }
  RecursiveCTEEpochProgress& GetEpochProgress() { return epoch_progress; }
  bool AllowsExecutorReuse() const { return allow_executor_reuse; }
  bool HasMaterializedInvariantPipelines() const {
    return invariant_meta_pipelines_materialized;
  }
  void MarkInvariantPipelinesMaterialized() {
    invariant_meta_pipelines_materialized = true;
  }

 protected:
  //! Logs the invocation; the mode destructors call it while their state is
  //! still alive
  void LogMetrics(std::span<const std::unique_ptr<RecursiveCTEPartialKeyIndex>>
                    partial_key_indexes);

  const PhysicalRecursiveCTE& op;
  ClientContext& context;
  const bool allow_executor_reuse;
  RecursiveCTEMetrics metrics;
  RecursiveCTESchedulerState scheduler;
  RecursiveCTEEpochProgress epoch_progress;
  //! Whether invariant recursive meta-pipelines have already been materialized
  //! for this state
  bool invariant_meta_pipelines_materialized = false;
  //! Optional epoch distributions and capacity metrics, allocated only when
  //! structured logging is active
  std::unique_ptr<RecursiveCTEEpochMetrics> epoch_metrics;
  absl::Mutex intermediate_table_lock;
};

}  // namespace duckdb
